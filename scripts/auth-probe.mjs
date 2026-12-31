import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import { checkConcurrentAccess } from './auth-concurrency.mjs';
import { checkAuthProperties } from './auth-properties.mjs';
import { availablePort, launch, stop, waitForListening } from './http-fixture.mjs';

const root = mkdtempSync(path.join(tmpdir(), 'memory-auth-'));
const version = '2026-07-28';
const grants = {
  admin: { '*': 'manage' },
  alice: { alpha: 'write', shared: 'read' },
  bob: { beta: 'write', shared: 'read' },
};
const tokens = new Map();
let policyCalls = 0,
  fault = '',
  lastPolicy,
  introspectionAuth;
let key, keys, oidcOnly;
async function rotate(kid) {
  const pair = await generateKeyPair('RS256');
  key = pair.privateKey;
  keys = [{ ...(await exportJWK(pair.publicKey)), kid, alg: 'RS256' }];
}
const provider = createServer(async (req, res) => {
  res.setHeader('content-type', 'application/json');
  let body = '';
  for await (const part of req) body += part;
  const send = (value) => res.end(JSON.stringify(value));
  if (oidcOnly && req.url === '/.well-known/oauth-authorization-server')
    return res.writeHead(404).end();
  if (
    req.url === '/.well-known/oauth-authorization-server' ||
    req.url === '/.well-known/openid-configuration'
  )
    return send({
      issuer,
      subject_types_supported: ['public'],
      id_token_signing_alg_values_supported: ['RS256'],
      authorization_endpoint: `${issuer}/authorize`,
      token_endpoint: `${issuer}/token`,
      jwks_uri: `${issuer}/keys?set=1`,
      introspection_endpoint: `${issuer}/inspect?set=1`,
      response_types_supported: ['code'],
      code_challenge_methods_supported: ['S256'],
    });
  if (req.url === '/keys?set=1') return send({ keys });
  if (req.url === '/inspect?set=1') {
    if (fault === 'introspection') return send({ error: 'internal error' });
    introspectionAuth = req.headers.authorization;
    const payload = tokens.get(new URLSearchParams(body).get('token'));
    return send(payload ? { active: true, ...payload } : { active: false });
  }
  if (req.url === '/grants') {
    policyCalls++;
    lastPolicy = { authorization: req.headers.authorization, body: JSON.parse(body) };
    if (fault === 'timeout') return;
    if (fault === 'bad') return send({ spaces: { alpha: 'invalid' } });
    if (fault === 'down') {
      res.statusCode = 503;
      return send({ error: 'private message' });
    }
    return send({ spaces: grants[lastPolicy.body.subject] ?? {} });
  }
  res.writeHead(404).end();
});
await new Promise((resolve) => provider.listen(0, '127.0.0.1', resolve));
const issuer = `http://127.0.0.1:${provider.address().port}`;
const mapping = path.join(root, 'mapping.json');
writeFileSync(mapping, JSON.stringify({ claim: 'groups', mapping: grants }));
async function scenario(verification, source) {
  oidcOnly = source === 'mapping';
  const port = await availablePort();
  const origin = `http://127.0.0.1:${port}`;
  const url = `${origin}/mcp`;
  const child = launch(path.join(root, `${verification}-${source}`), {
    SIMPLE_MEMORY_HTTP_PORT: String(port),
    SIMPLE_MEMORY_HTTP_HOST: '127.0.0.1',
    SIMPLE_MEMORY_ACCESS_MODE: 'oauth',
    SIMPLE_MEMORY_HTTP_PUBLIC_URL: url,
    SIMPLE_MEMORY_OAUTH_ISSUER: issuer,
    ...(verification === 'jwt' && source === 'claim'
      ? {}
      : {
          SIMPLE_MEMORY_OAUTH_VERIFICATION: verification,
          SIMPLE_MEMORY_OAUTH_GRANT_SOURCE: source,
        }),
    ...(verification === 'introspection'
      ? { SIMPLE_MEMORY_OAUTH_CLIENT_ID: 'test', SIMPLE_MEMORY_OAUTH_CLIENT_SECRET: 'fixture' }
      : {}),
    ...(source === 'mapping' ? { SIMPLE_MEMORY_OAUTH_MAPPING_FILE: mapping } : {}),
    ...(source === 'external'
      ? {
          SIMPLE_MEMORY_OAUTH_GRANTS_URL: `${issuer}/grants`,
          SIMPLE_MEMORY_OAUTH_GRANTS_TOKEN: 'service-secret',
        }
      : {}),
  });
  const token = async (sub, scope = 'memory:manage', extra = {}) => {
    const claims = {
      iss: issuer,
      aud: url,
      sub,
      scope,
      exp: Math.floor(Date.now() / 1000) + 300,
      ...(source === 'claim'
        ? { simple_memory_access: { spaces: grants[sub] ?? {} } }
        : source === 'mapping'
          ? { groups: [sub] }
          : {}),
      ...extra,
    };
    if (verification === 'introspection') {
      const opaque = randomUUID();
      tokens.set(opaque, claims);
      return opaque;
    }
    return new SignJWT(claims)
      .setProtectedHeader({ alg: 'RS256', kid: keys[0].kid, typ: 'at+jwt' })
      .sign(key);
  };
  function rpc(t, method, params = {}, headers = {}, legacy = false) {
    const name = params.name ?? params.uri;
    return fetch(url, {
      method: 'POST',
      headers: {
        Accept: 'application/json, text/event-stream',
        'Content-Type': 'application/json',
        ...(t ? { Authorization: `Bearer ${t}` } : {}),
        ...(legacy
          ? { 'MCP-Protocol-Version': '2025-11-25' }
          : {
              'MCP-Protocol-Version': version,
              'Mcp-Method': method,
              ...(name ? { 'Mcp-Name': name } : {}),
            }),
        ...headers,
      },
      body: JSON.stringify({
        id: 1,
        jsonrpc: '2.0',
        method,
        params: {
          ...params,
          ...(legacy
            ? {}
            : {
                _meta: {
                  'io.modelcontextprotocol/protocolVersion': version,
                  'io.modelcontextprotocol/clientInfo': { name: 'probe', version: '1' },
                  'io.modelcontextprotocol/clientCapabilities': {},
                },
              }),
        },
      }),
    });
  }
  async function call(t, name, args = {}, denied = false) {
    const res = await rpc(t, 'tools/call', { name, arguments: args });
    const raw = await res.text();
    assert.equal(res.status, 200, `${name} ${raw}`);
    const result = JSON.parse(raw).result;
    assert.equal(Boolean(result?.isError), denied, `${name} ${raw}`);
    if (!denied) assert.ok(result.structuredContent, raw);
    return result.structuredContent;
  }
  try {
    await waitForListening(child);
    const admin = await token('admin'),
      alice = await token('alice'),
      bob = await token('bob'),
      reader = await token('admin', 'memory:read');
    assert.equal(
      (await rpc(admin, 'tools/list', {}, { Authorization: `Bearer ${admin} extra` })).status,
      400,
    );
    assert.equal((await fetch(`${url}?access_token=invalid`)).status, 400);
    const missing = await rpc(null, 'tools/list');
    assert.equal(missing.status, 401);
    const metadata = missing.headers
      .get('www-authenticate')
      .match(/resource_metadata="([^"]+)"/)[1];
    assert.equal(metadata, `${origin}/.well-known/oauth-protected-resource/mcp`);
    const doc = await (await fetch(metadata)).json();
    assert.equal(doc.resource, url);
    assert.deepEqual(doc.authorization_servers, [issuer]);
    for (const extra of [
      { aud: 'other' },
      { iss: 'https://other.invalid' },
      { exp: 1 },
      { sub: '' },
      { nbf: Math.floor(Date.now() / 1000) + 3600 },
    ]) {
      assert.equal(
        (await rpc(await token('admin', 'memory:read', extra), 'tools/list')).status,
        401,
      );
    }
    const request = {
      name: 'memory_create',
      arguments: { spaceId: 'alpha', content: 'forbidden' },
    };
    const mixed = await token('admin', 'memory:read', { scp: ['memory:manage'] });
    assert.equal((await rpc(mixed, 'tools/call', request)).status, 403);
    const fallback = await token('admin', undefined, { scope: undefined, scp: ['memory:read'] });
    assert.equal((await rpc(fallback, 'tools/list')).status, 200);
    const insufficient = await rpc(reader, 'tools/call', request);
    assert.equal(insufficient.status, 403);
    assert.match(insufficient.headers.get('www-authenticate'), /insufficient_scope.*memory:write/);
    for (const id of ['alpha', 'beta', 'shared'])
      await call(admin, 'space_create', { id, name: id });
    const a = await call(alice, 'memory_create', { spaceId: 'alpha', content: 'marker alpha' });
    const b = await call(bob, 'memory_create', { spaceId: 'beta', content: 'marker private' });
    await call(admin, 'memory_create', { spaceId: 'shared', content: 'marker shared' });
    await call(alice, 'memory_get', { memoryId: b.id }, true);
    await call(alice, 'memory_create', { spaceId: 'shared', content: 'forbidden' }, true);
    assert.deepEqual((await call(alice, 'space_list')).items.map((x) => x.id).sort(), [
      'alpha',
      'shared',
    ]);
    if (source === 'claim') {
      assert.equal(
        (
          await rpc(
            await token('admin', 'memory:read', { simple_memory_access: null }),
            'tools/list',
          )
        ).status,
        401,
      );
    }
    const callsBefore = policyCalls;
    assert.deepEqual(await (await fetch(`${origin}/healthz`)).json(), { status: 'ok' });
    assert.deepEqual(await (await fetch(`${origin}/readyz`)).json(), { ready: true });
    assert.equal(
      (await fetch(`${origin}/healthz`, { headers: { Origin: 'https://invalid.example' } })).status,
      403,
    );
    assert.equal((await rpc(admin, 'tools/list')).status, 200);
    assert.equal(policyCalls, callsBefore);
    assert.equal((await rpc('invalid', 'tools/list')).status, 401);
    assert.equal((await rpc(await token('admin', 'unrelated'), 'tools/list')).status, 403);
    assert.equal(
      (await rpc(admin, 'tools/call', request, { 'Mcp-Name': 'space_list' })).status,
      400,
    );
    assert.equal((await rpc(reader, 'tools/call', request, {}, true)).status, 403);
    assert.equal(
      (await rpc(admin, 'tools/call', { name: 'space_list', arguments: {} }, {}, true)).status,
      200,
    );
    assert.equal(
      (await rpc(reader, 'tools/call', { name: 'memory_status', arguments: { probeModels: true } }))
        .status,
      403,
    );
    assert.equal(
      (
        await rpc(await token('admin', 'memory:write'), 'tools/call', {
          name: 'space_delete',
          arguments: { spaceId: 'shared' },
        })
      ).status,
      403,
    );
    await call(alice, 'memory_delete', { memoryId: a.id }, true);
    await call(alice, 'space_delete', { spaceId: 'alpha' }, true);
    await call(alice, 'memory_status', { probeModels: true }, true);
    const status = await call(alice, 'memory_status');
    assert.equal(status.memories.active, 2);
    assert.equal((await call(admin, 'memory_status')).memories.active, 3);
    const link = { fromMemoryId: a.id, toMemoryId: b.id, relation: 'references' };
    await call(alice, 'memory_link', link, true);
    await call(admin, 'memory_link', link);
    const traversal = await call(alice, 'memory_traverse', { memoryId: a.id, maxDepth: 1 });
    assert.ok(!JSON.stringify(traversal).includes(b.id));
    const search = await call(alice, 'memory_search', {
      query: 'marker',
      mode: 'lexical',
      expandRelations: true,
    });
    assert.ok(search.results.some((x) => x.id === a.id));
    assert.ok(!JSON.stringify(search).includes(b.id));
    const page = await call(alice, 'memory_list', { limit: 1 });
    assert.ok(page.nextCursor);
    const next = await call(alice, 'memory_list', { limit: 1, cursor: page.nextCursor });
    assert.equal(next.nextCursor, undefined);
    assert.ok(!JSON.stringify([page, next]).includes(b.id));
    await call(alice, 'memory_feedback', {
      memoryId: a.id,
      scope: 'content',
      signal: 'verified',
      actorType: 'system',
      actorId: 'fake',
    });
    const feedback = await call(admin, 'memory_feedback_list', {
      memoryId: a.id,
      includeDetails: true,
    });
    assert.equal(feedback.items[0].actorId, 'alice');
    for (const suffix of ['', '/history']) {
      const params = { uri: `memory://spaces/beta/memories/${b.id}${suffix}` };
      const denied = await (await rpc(alice, 'resources/read', params)).json();
      assert.ok(denied.error);
      assert.ok((await (await rpc(bob, 'resources/read', params)).json()).result.contents.length);
      // Even a caller who can read both spaces must use the memory's actual URI.
      const wrongSpace = { uri: `memory://spaces/alpha/memories/${b.id}${suffix}` };
      assert.ok((await (await rpc(admin, 'resources/read', wrongSpace)).json()).error);
    }
    const nobody = await token('nobody');
    assert.deepEqual((await call(nobody, 'space_list')).items, []);
    assert.deepEqual(
      (await call(nobody, 'memory_search', { query: 'marker', mode: 'lexical' })).results,
      [],
    );
    if (source === 'external') {
      const count = policyCalls;
      await call(alice, 'memory_get', { memoryId: a.id });
      assert.equal(policyCalls, count + 1);
      assert.deepEqual(lastPolicy, {
        authorization: 'Bearer service-secret',
        body: { issuer, subject: 'alice', resource: url },
      });
      const saved = grants.alice;
      grants.alice = {};
      await call(alice, 'memory_get', { memoryId: a.id }, true);
      grants.alice = saved;
      for (fault of verification === 'jwt' ? ['bad', 'down', 'timeout'] : ['bad', 'down']) {
        const failed = await rpc(admin, 'tools/call', request);
        assert.equal(failed.status, 503);
        assert.deepEqual(await failed.json(), { error: 'temporarily_unavailable' });
      }
      fault = '';
      await call(alice, 'memory_get', { memoryId: a.id });
      assert.equal((await call(admin, 'memory_status')).memories.active, 3);
    }
    if (verification === 'introspection') {
      fault = 'introspection';
      const unavailable = await rpc(admin, 'tools/list');
      assert.equal(unavailable.status, 500);
      assert.ok(!(await unavailable.text()).includes('internal error'));
      fault = '';
      if (source === 'claim') {
        tokens.get(alice).simple_memory_access = { spaces: {} };
        await call(alice, 'memory_get', { memoryId: a.id }, true);
      }
      await call(admin, 'memory_get', { memoryId: a.id });
      assert.equal(introspectionAuth, `Basic ${Buffer.from('test:fixture').toString('base64')}`);
      tokens.delete(alice);
      assert.equal((await rpc(alice, 'tools/list')).status, 401);
    } else {
      assert.equal(
        (await rpc(await token('admin', 'memory:manage', { token_use: 'id' }), 'tools/list'))
          .status,
        401,
      );
    }
    if (verification === 'jwt' && source === 'claim') {
      await checkConcurrentAccess({ token, rpc, call });
      // jose throttles JWKS refreshes for 30 seconds after fetching keys.
      await rotate('next');
      await delay(30500);
      assert.equal((await rpc(await token('admin'), 'tools/list')).status, 200);
      assert.equal((await rpc(admin, 'tools/list')).status, 401);
    }
    console.log(verification, source, 'passed');
  } finally {
    await stop(child);
  }
}
try {
  checkAuthProperties();
  await rotate('first');
  for (const [options, reason] of [
    [{ SIMPLE_MEMORY_OAUTH_VERIFICATION: 'introspection' }, 'SIMPLE_MEMORY_OAUTH_CLIENT_ID'],
    [{ SIMPLE_MEMORY_OAUTH_MAPPING_FILE: mapping }, 'Unexpected SIMPLE_MEMORY_OAUTH_MAPPING_FILE'],
    [
      {
        SIMPLE_MEMORY_OAUTH_GRANT_SOURCE: 'external',
        SIMPLE_MEMORY_OAUTH_GRANTS_URL: 'http://policy.invalid',
      },
      'must use HTTPS',
    ],
  ]) {
    const child = launch(root, {
      SIMPLE_MEMORY_ACCESS_MODE: 'oauth',
      SIMPLE_MEMORY_HTTP_PUBLIC_URL: `${issuer}/mcp`,
      SIMPLE_MEMORY_OAUTH_ISSUER: issuer,
      ...options,
    });
    try {
      await assert.rejects(waitForListening(child), (error) => error.message.includes(reason));
    } finally {
      await stop(child);
    }
  }
  for (const verification of ['introspection', 'jwt'])
    for (const source of ['mapping', 'external', 'claim']) await scenario(verification, source);
} finally {
  provider.closeAllConnections();
  provider.close();
  rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
}

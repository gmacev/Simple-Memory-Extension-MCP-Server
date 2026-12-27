#!/usr/bin/env node
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { availablePort, launch, stop, waitForListening } from './http-fixture.mjs';

const dataDir = mkdtempSync(path.join(tmpdir(), 'simple-memory-http-'));

function assert(condition, message) {
  if (!condition) throw new Error(`HTTP probe assertion failed: ${message}`);
}

function toolResult(response) {
  const text = response.content.find((item) => item.type === 'text');
  if (!text) throw new Error('HTTP tool did not return JSON text content');
  const parsed = JSON.parse(text.text);
  assert(text.text === JSON.stringify(parsed), 'HTTP tool result must be minified JSON');
  assert(
    response.structuredContent !== undefined,
    'HTTP tool result must include structuredContent',
  );
  assert(
    JSON.stringify(response.structuredContent) === text.text,
    'HTTP structuredContent must match JSON text',
  );
  return parsed;
}

async function expectStartupFailure(child, expectedMessage) {
  const output = await new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('HTTP server did not reject unsafe startup')),
      15_000,
    );
    let stderr = '';
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString('utf8');
    });
    child.once('exit', () => {
      clearTimeout(timer);
      resolve(stderr);
    });
    child.once('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
  });
  assert(output.includes(expectedMessage), `startup failure must explain: ${expectedMessage}`);
}

async function probeOpenLoopbackServer(port) {
  const allowedOrigin = `http://127.0.0.1:${port}`;
  const child = launch(dataDir, {
    SIMPLE_MEMORY_ACCESS_MODE: 'open',
    SIMPLE_MEMORY_HTTP_HOST: '127.0.0.1',
    SIMPLE_MEMORY_HTTP_PORT: String(port),
    SIMPLE_MEMORY_HTTP_ALLOWED_ORIGINS: allowedOrigin,
  });
  let client;
  try {
    await waitForListening(child);
    const health = await fetch(`http://127.0.0.1:${port}/healthz`);
    assert(health.status === 200, 'liveness endpoint must return 200');
    const healthBody = await health.json();
    assert(healthBody.status === 'ok', 'liveness endpoint must report ok');
    const readiness = await fetch(`http://127.0.0.1:${port}/readyz`);
    assert(readiness.status === 200, 'ready server must return 200');
    const readinessBody = await readiness.json();
    assert(readinessBody.ready === true, 'readiness endpoint must report ready');
    assert(
      Object.keys(readinessBody).length === 1 && Object.keys(healthBody).length === 1,
      'public probes must expose only status',
    );
    const endpoint = new URL(`http://127.0.0.1:${port}/mcp`);
    const forbidden = await fetch(endpoint, {
      method: 'POST',
      headers: { Origin: 'https://attacker.example' },
    });
    assert(forbidden.status === 403, 'an unapproved Origin header must be rejected');
    client = new Client(
      { name: 'simple-memory-http-open-probe', version: '3.10.3' },
      { versionNegotiation: { mode: 'auto' } },
    );
    await client.connect(
      new StreamableHTTPClientTransport(endpoint, {
        requestInit: { headers: { Origin: allowedOrigin } },
      }),
    );
    const response = await client.callTool({
      name: 'memory_status',
      arguments: { probeModels: false },
    });
    assert(!response.isError, 'loopback open-mode HTTP tool invocation');
    toolResult(response);
  } finally {
    if (client) await client.close();
    await stop(child);
  }
}

async function run() {
  const openPort = await availablePort();
  await probeOpenLoopbackServer(openPort);

  const unsafePort = await availablePort();
  await expectStartupFailure(
    launch(dataDir, {
      SIMPLE_MEMORY_ACCESS_MODE: 'open',
      SIMPLE_MEMORY_HTTP_HOST: '0.0.0.0',
      SIMPLE_MEMORY_HTTP_PORT: String(unsafePort),
      SIMPLE_MEMORY_HTTP_ALLOWED_ORIGINS: `http://127.0.0.1:${unsafePort}`,
    }),
    'Open HTTP access may only bind to loopback',
  );

  const legacyPort = await availablePort();
  await expectStartupFailure(
    launch(dataDir, {
      SIMPLE_MEMORY_HTTP_HOST: '127.0.0.1',
      SIMPLE_MEMORY_HTTP_PORT: String(legacyPort),
      SIMPLE_MEMORY_HTTP_TOKEN: 'obsolete-token',
    }),
    'SIMPLE_MEMORY_HTTP_TOKEN is no longer supported',
  );

  return {
    ok: true,
    openLoopback: true,
    healthAndReadiness: true,
    originValidation: true,
    unauthenticatedNonLoopbackRefused: true,
    legacySharedTokenRefused: true,
  };
}

let outcome;
try {
  outcome = await run();
} finally {
  rmSync(dataDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 250 });
}
process.stdout.write(`${JSON.stringify(outcome, null, 2)}\n`);

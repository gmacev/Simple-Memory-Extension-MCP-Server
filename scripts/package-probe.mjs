#!/usr/bin/env node
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  access,
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  rmdir,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { inc } from 'semver';
import * as sqliteVec from 'sqlite-vec';

const npmCli = process.env.npm_execpath;
if (!npmCli) throw new Error('Run this probe through npm');
const npxCli = path.join(path.dirname(npmCli), 'npx-cli.js');
const models = !process.argv.includes('--models-disabled');
const temp = await mkdtemp(path.join(tmpdir(), 'simple-memory-package-'));
const data = path.join(temp, 'data');
const database = path.join(data, 'memory.db');
const runtime = path.join(data, 'model-runtime');
const deadlineMs = 20 * 60_000;
let client;
let previousClient;
let concurrentClient;
let registry;

function packPackage(cwd = process.cwd(), extraArguments = []) {
  const packed = JSON.parse(
    execFileSync(
      process.execPath,
      [npmCli, 'pack', '--json', '--pack-destination', temp, ...extraArguments],
      { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] },
    ),
  );
  const [pack] = Array.isArray(packed) ? packed : Object.values(packed);
  return pack;
}

async function changePackedFile(file, pattern, replacement) {
  const original = await readFile(file, 'utf8');
  const modified = original.replace(pattern, replacement);
  assert.notEqual(modified, original, `Could not update package fixture ${file}`);
  await writeFile(file, modified);
}

async function stageUpgrade(original) {
  const fixture = path.join(temp, 'upgrade-fixture');
  for (const { path: file } of original.files) {
    const destination = path.join(fixture, file);
    await mkdir(path.dirname(destination), { recursive: true });
    await copyFile(file, destination);
  }
  const manifestPath = path.join(fixture, 'package.json');
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
  manifest.version = inc(manifest.version, 'patch');
  assert.ok(manifest.version, 'package version must be valid semver');
  await writeFile(manifestPath, JSON.stringify(manifest));
  const worker = path.join(fixture, 'python', 'src', 'simple_memory_models', '__init__.py');
  await writeFile(
    worker,
    `${await readFile(worker, 'utf8')}\n# Updated worker in the package probe\n`,
  );
  await changePackedFile(
    path.join(fixture, 'dist', 'config.js'),
    /^export const DEFAULT_QUERY_INSTRUCTION = [^\r\n]+$/mu,
    "export const DEFAULT_QUERY_INSTRUCTION = 'Look up useful recorded facts and evidence.';",
  );
  await changePackedFile(
    path.join(fixture, 'dist', 'storage', 'migrations', 'index.js'),
    'export const currentSchemaVersion =',
    `migrations.push({
      version: migrations.at(-1).version + 1,
      name: 'package-probe-upgrade',
      sql: 'CREATE TABLE package_probe_upgrade (id INTEGER PRIMARY KEY);',
    });
    export const currentSchemaVersion =`,
  );
  return { pack: packPackage(fixture, ['--ignore-scripts']), manifest };
}

async function startRegistry(original, upgrade) {
  const versions = {};
  const tarballs = new Map();
  const name = original.name;
  let latest = original.version;
  registry = createServer((request, response) => {
    if (request.url === `/${name}`) {
      response.setHeader('content-type', 'application/json');
      response.end(JSON.stringify({ name, 'dist-tags': { latest }, versions }));
    } else if (tarballs.has(request.url)) {
      response.setHeader('content-type', 'application/octet-stream');
      response.end(tarballs.get(request.url));
    } else {
      response.writeHead(302, { location: `https://registry.npmjs.org${request.url}` }).end();
    }
  });
  await new Promise((resolve) => registry.listen(0, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${registry.address().port}`;
  const manifest = JSON.parse(await readFile('package.json', 'utf8'));
  for (const { pack, manifest: versionManifest } of [{ pack: original, manifest }, upgrade]) {
    const tarball = `/${name}/-/${pack.filename}`;
    tarballs.set(tarball, await readFile(path.join(temp, pack.filename)));
    versions[pack.version] = {
      ...versionManifest,
      dist: { tarball: `${url}${tarball}`, integrity: pack.integrity, shasum: pack.shasum },
    };
  }
  return {
    url,
    spec: `${name}@latest`,
    promote: (version) => {
      latest = version;
    },
  };
}

async function connect(distribution, extraEnv = {}) {
  const env = {
    ...process.env,
    npm_config_cache: path.join(temp, 'npm-cache'),
    npm_config_registry: distribution.url,
    npm_config_audit: 'false',
    SIMPLE_MEMORY_DATA_DIR: data,
    SIMPLE_MEMORY_MODELS: models ? 'enabled' : 'disabled',
    SIMPLE_MEMORY_DEVICE: 'cpu',
    SIMPLE_MEMORY_TORCH_BACKEND: 'cpu',
    ...extraEnv,
  };
  for (const name of [
    'SIMPLE_MEMORY_DB_PATH',
    'SIMPLE_MEMORY_PYTHON',
    'SIMPLE_MEMORY_PYTHON_PROJECT',
    'SIMPLE_MEMORY_UV',
    'npm_config_package',
  ]) {
    delete env[name];
  }
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [npxCli, '--yes', '--prefer-online', distribution.spec],
    cwd: temp,
    env,
  });
  const connected = new Client({ name: 'simple-memory-package-probe', version: '1.0.0' });
  try {
    await connected.connect(transport, { timeout: 180_000 });
    return connected;
  } catch (error) {
    await connected.close();
    throw error;
  }
}

async function call(name, arguments_ = {}, target = client) {
  const result = await target.callTool({ name, arguments: arguments_ }, undefined, {
    timeout: 180_000,
  });
  assert.ok(!result.isError, JSON.stringify(result.content));
  return result.structuredContent;
}

async function waitForIndexed(minimumIndexed = 1, target = client) {
  const expires = Date.now() + deadlineMs;
  while (Date.now() < expires) {
    const status = await call('memory_status', {}, target);
    assert.notEqual(status.modelRuntime, 'failed', 'automatic model setup failed');
    if (
      status.modelRuntime === 'ready' &&
      status.memories.indexed >= minimumIndexed &&
      !status.pendingJobs &&
      !status.runningJobs
    ) {
      return;
    }
    await delay(500);
  }
  assert.fail('Timed out waiting for the packaged server to finish indexing');
}

function dbValue(sql, ...bindings) {
  const db = new DatabaseSync(database, { readOnly: true, allowExtension: true });
  try {
    sqliteVec.load(db);
    const row = db.prepare(sql).get(...bindings);
    return row === undefined ? undefined : Object.values(row)[0];
  } finally {
    db.close();
  }
}

try {
  const pack = packPackage();
  const files = pack.files.map((file) => file.path);
  const localeData = 'retrieval/locale-date-data.json';
  for (const file of [
    'dist/index.js',
    'dist/cli.js',
    `dist/${localeData}`,
    'python/.python-version',
    'python/bootstrap_runtime.py',
    'python/uv-wheels.json',
    'python/uv.lock',
    'python/src/simple_memory_models/amd.py',
    'python/src/simple_memory_models/worker.py',
  ]) {
    assert.ok(files.includes(file), `Missing ${file} in the tarball`);
  }
  assert.ok(
    !files.some((file) => /(?:^|\/)(?:\.venv|__pycache__|\.env|tests)(?:\/|$)/u.test(file)),
  );
  const tarball = path.join(temp, pack.filename);
  for (const file of files) {
    assert.doesNotMatch(file, /\.(?:map|d\.ts)$/u);
  }
  const readPacked = (file) =>
    execFileSync('tar', ['-xOzf', tarball, `package/${file}`], { encoding: 'utf8' });
  const manifest = JSON.parse(readPacked('package.json'));
  assert.equal(manifest.types, undefined);
  const source = JSON.parse(await readFile(`src/${localeData}`, 'utf8'));
  assert.equal(readPacked(`dist/${localeData}`), JSON.stringify(source));
  const upgrade = await stageUpgrade(pack);
  const distribution = await startRegistry(pack, upgrade);
  // Start both against the same empty database and npm cache. Track opened
  // clients even when one connection fails so finally can close both.
  const clients = [];
  async function startClient() {
    const connected = await connect(distribution);
    clients.push(connected);
    const first = clients.length === 1;
    const status = await call('memory_status', {}, connected);
    assert.equal(connected.getServerVersion()?.version, pack.version);
    assert.equal(status.vectorAvailable, true);
    if (models && first) {
      assert.equal(status.modelRuntime, 'preparing', 'first handshake waits for setup');
      assert.match(status.modelRuntimeMessage, /^Simple Memory is /u);
    }
    return status;
  }
  const starts = await Promise.allSettled([startClient(), startClient()]);
  [client, concurrentClient] = clients;
  for (const result of starts) {
    if (result.status === 'rejected') throw result.reason;
  }
  const initial = starts[0].value;
  const details = (server) => call('memory_status', { includeDetails: true }, server);
  const originalHost = (await details(client)).serverPid;
  assert.ok(originalHost);
  assert.equal((await details(concurrentClient)).serverPid, originalHost);
  const memory = {
    title: 'Archived lighthouse equipment',
    content: 'The lighthouse keeper stores the emergency radio in a blue locker.',
    idempotencyKey: 'package-probe-lighthouse',
  };
  const created = await call('memory_create', memory);
  const id = created.id;
  // With models disabled leave the original host's reader cold until npx upgrades in place.
  if (models) {
    const lexical = await call('memory_search', { query: 'lighthouse', mode: 'lexical' });
    assert.equal(lexical.results[0]?.id, id);
    await Promise.all([waitForIndexed(), waitForIndexed(1, concurrentClient)]);
    const privatePython = await readdir(path.join(runtime, 'tools', 'python'));
    const pythonVersion = (await readFile('python/.python-version', 'utf8')).trim();
    const interpreterPrefix = `cpython-${pythonVersion}`;
    assert.ok(
      privatePython.some(
        (name) =>
          name.startsWith(`${interpreterPrefix}.`) || name.startsWith(`${interpreterPrefix}-`),
      ),
      'launch should automatically install a private CPython runtime',
    );
    const semantic = await call('memory_search', {
      query: 'Where is the backup communication device kept?',
      mode: 'quality',
    });
    assert.equal(semantic.results[0]?.id, id);
    assert.ok(!semantic.degraded, semantic.degradationReason);
    const loaded = await details(client);
    assert.ok(loaded.modelWorkerPid);
    assert.equal(loaded.modelWorkerStarts, 1);
    assert.equal((await details(concurrentClient)).modelWorkerPid, loaded.modelWorkerPid);
  }
  // Release the extra process before npx installs the upgrade, particularly on Windows.
  await concurrentClient.close();
  concurrentClient = undefined;
  previousClient = client;
  client = undefined;

  const generation = models
    ? dbValue('SELECT id FROM embedding_index_generations WHERE is_current = 1')
    : undefined;
  const environments = models ? await readdir(path.join(runtime, 'environments')) : [];
  if (models) {
    const ready = environments.find((entry) => entry.endsWith('.ready'));
    assert.ok(ready, 'managed Python environment should be ready');
    const python = path.join(
      runtime,
      'environments',
      path.basename(ready, '.ready'),
      process.platform === 'win32' ? 'Scripts/python.exe' : 'bin/python',
    );
    execFileSync(python, ['-I', 'python/tests/transformers_import_probe.py'], { stdio: 'inherit' });
    execFileSync(python, ['-I', 'python/tests/reranker_probe.py'], { stdio: 'inherit' });
  }
  if (models && process.platform === 'win32') {
    const installDir = path.join(runtime, 'tools', 'python');
    const minorLink = (await readdir(installDir, { withFileTypes: true })).find(
      (entry) => entry.isSymbolicLink() && /^cpython-\d+\.\d+-windows-/u.test(entry.name),
    );
    if (minorLink) await rmdir(path.join(installDir, minorLink.name));
    const version = (await readFile('python/.python-version', 'utf8')).trim();
    const arch = process.arch === 'x64' ? 'x86_64' : 'aarch64';
    const junction = path.join(installDir, `cpython-${version}-windows-${arch}-none`);
    await symlink(path.join(installDir, 'missing-patch-directory'), junction, 'junction');
    await assert.rejects(access(path.join(junction, 'python.exe')), { code: 'ENOENT' });
  }
  distribution.promote(upgrade.pack.version);
  client = await connect(distribution, { HF_HUB_OFFLINE: '1' });
  assert.equal(client.getServerVersion()?.version, upgrade.pack.version);
  const upgraded = await call('memory_status');
  const upgradedHost = (await details(client)).serverPid;
  assert.ok(upgradedHost);
  assert.notEqual(upgradedHost, originalHost);
  assert.equal((await details(previousClient)).serverPid, originalHost);
  assert.equal(upgraded.schemaVersion, initial.schemaVersion + 1);
  assert.equal(
    dbValue('SELECT name FROM schema_migrations WHERE version = ?', upgraded.schemaVersion),
    'package-probe-upgrade',
  );
  const backupPrefix = `memory.db.backup-v${initial.schemaVersion}-to-v${upgraded.schemaVersion}-`;
  assert.ok((await readdir(data)).some((file) => file.startsWith(backupPrefix)));
  const retained = await call('memory_get', { memoryId: id });
  assert.equal(retained.id, id);
  if (models) {
    const retried = await call('memory_create', memory);
    assert.equal(retried.id, id);
    await waitForIndexed();
    assert.notEqual(
      dbValue('SELECT id FROM embedding_index_generations WHERE is_current = 1'),
      generation,
      'embedding profile change should automatically produce a new generation',
    );
    assert.deepEqual(await readdir(path.join(runtime, 'environments')), environments);
    const priorSearch = await call(
      'memory_search',
      { query: 'lighthouse radio', mode: 'quality' },
      previousClient,
    );
    assert.equal(priorSearch.results[0]?.id, id);
    assert.equal(
      priorSearch.degraded,
      true,
      'old process must not report a compatible active index',
    );
    assert.equal(
      (await readdir(path.join(runtime, 'workers'))).filter((file) => /^[a-f0-9]{24}$/u.test(file))
        .length,
      2,
      'worker files should update without recreating the Python environment',
    );
  }
  // Both versions stay connected. Each must see the other writer's commits.
  const sessions = [
    { server: previousClient, item: 'sextant' },
    { server: client, item: 'compass' },
  ];
  const writes = await Promise.all(
    sessions.map(({ server, item }) =>
      call('memory_create', { title: 'Spare supplies', content: `Stored a ${item}.` }, server),
    ),
  );
  assert.notEqual(writes[0].id, writes[1].id);
  if (models) {
    assert.equal(writes[0].indexStatus, 'pending');
    await waitForIndexed(3);
    for (const write of writes) {
      assert.equal(dbValue('SELECT index_status FROM memories WHERE id = ?', write.id), 'ready');
    }
  }
  await Promise.all(
    sessions.map(async ({ server }, index) => {
      const peer = 1 - index;
      const memoryId = writes[peer].id;
      const read = await call('memory_get', { memoryId }, server);
      assert.equal(read.id, memoryId);
      const query = sessions[peer].item;
      const search = await call('memory_search', { query, mode: 'lexical' }, server);
      assert.equal(search.results[0]?.id, memoryId);
    }),
  );

  // Relaunch only the older session through the same @latest cache.
  await previousClient.close();
  previousClient = undefined;
  concurrentClient = await connect(distribution, { HF_HUB_OFFLINE: '1' });
  assert.equal(concurrentClient.getServerVersion()?.version, upgrade.pack.version);
  assert.equal((await details(concurrentClient)).serverPid, upgradedHost);
  if (models) {
    const current = await details(client);
    assert.ok(current.modelWorkerPid);
    assert.equal(current.modelWorkerStarts, 1);
    assert.equal((await details(concurrentClient)).modelWorkerPid, current.modelWorkerPid);
  }
  for (const session of [client, concurrentClient]) {
    const status = await call('memory_status', {}, session);
    assert.equal(status.schemaVersion, upgraded.schemaVersion);
    assert.equal(status.memories.total, 3);
  }
  assert.equal(dbValue('PRAGMA integrity_check'), 'ok');
  assert.equal(dbValue('PRAGMA foreign_key_check'), undefined);
  if (models) {
    // A returning installation has no setup or indexing work to start Python.
    await concurrentClient.close();
    concurrentClient = undefined;
    await client.close();
    client = await connect(distribution, { HF_HUB_OFFLINE: '1' });
    await waitForIndexed(3);
    const idle = await details(client);
    assert.notEqual(idle.serverPid, upgradedHost);
    assert.equal(idle.modelWorkerStarts, 1);
    assert.ok(idle.modelLauncherPid);
    const { modelHealth } = await call('memory_status', { probeModels: true });
    assert.equal(modelHealth.embedding_loaded, false);
    assert.equal(modelHealth.reranker_loaded, false);
    const search = await call('memory_search', { query: 'lighthouse radio', mode: 'quality' });
    assert.equal(search.results[0]?.id, id);
    assert.ok(!search.degraded, search.degradationReason);
    const active = await details(client);
    assert.equal(active.modelWorkerPid, modelHealth.pid);
    assert.equal(active.modelWorkerStarts, 1);
  }
  if (process.env.SIMPLE_MEMORY_PACKAGE_OUTPUT) {
    await copyFile(tarball, process.env.SIMPLE_MEMORY_PACKAGE_OUTPUT);
  }
  console.log(
    `Packed installation, data migration and ${models ? 'semantic' : 'lexical'} search passed`,
  );
} finally {
  await client?.close();
  await concurrentClient?.close();
  await previousClient?.close();
  if (registry) await new Promise((resolve) => registry.close(resolve));
  await rm(temp, { recursive: true, force: true, maxRetries: 20, retryDelay: 200 });
}

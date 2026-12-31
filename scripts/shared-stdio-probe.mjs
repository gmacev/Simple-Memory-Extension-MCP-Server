#!/usr/bin/env node
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { loadConfig } from '../dist/config.js';
import {
  address,
  authenticate,
  localEndpoint,
  readTicket,
} from '../dist/transports/local-endpoint.js';

const dir = await mkdtemp(path.join(tmpdir(), 'simple-memory-shared-'));
Object.assign(process.env, {
  SIMPLE_MEMORY_DATA_DIR: dir,
  SIMPLE_MEMORY_DB_PATH: path.join(dir, 'scratch.db'),
  SIMPLE_MEMORY_ACCESS_MODE: 'open',
  SIMPLE_MEMORY_TRANSPORT: 'stdio',
  SIMPLE_MEMORY_MODELS: 'disabled',
  SIMPLE_MEMORY_DEVICE: 'cpu',
});
const config = loadConfig();
const endpoint = await localEndpoint(config);
const clients = new Set();
const pendingHosts = new Set();
async function open(env = {}, mode = 'auto') {
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.resolve('dist/index.js')],
    env: { ...process.env, ...env },
    stderr: 'inherit',
  });
  const client = new Client(
    { name: 'shared-host-probe', version: '1' },
    { versionNegotiation: { mode } },
  );
  clients.add(client);
  await client.connect(transport);
  async function call(name, args = {}) {
    const reply = await client.callTool({ name, arguments: args });
    assert.ok(!reply.isError, JSON.stringify(reply.content));
    return reply.structuredContent;
  }
  const status = () => call('memory_status', { includeDetails: true });
  const pid = (await status()).serverPid;
  if (pid) pendingHosts.add(pid);
  return { client, transport, call, status, pid };
}
async function waitExited(pid) {
  for (let i = 0; i < 200; i++) {
    try {
      process.kill(pid, 0);
    } catch (error) {
      if (error.code === 'ESRCH') {
        // A later process can reuse this PID before final cleanup.
        pendingHosts.delete(pid);
        return;
      }
      throw error;
    }
    await delay(50);
  }
  assert.fail(`Process ${pid} did not exit after last client closed`);
}

async function checkProvisioningPaths() {
  const saved = { ...process.env };
  try {
    delete process.env.SIMPLE_MEMORY_PYTHON;
    delete process.env.SIMPLE_MEMORY_PYTHON_PROJECT;
    delete process.env.SIMPLE_MEMORY_TORCH_BACKEND;
    process.env.SIMPLE_MEMORY_MODELS = 'enabled';
    process.env.SIMPLE_MEMORY_UV = 'probe-uv';
    const tools = path.join(dir, 'tools');
    await mkdir(tools);
    const ticket = async () => (await localEndpoint(loadConfig())).ticket;
    const initial = await ticket();
    process.env.PATH = tools + path.delimiter + process.env.PATH;
    assert.equal(await ticket(), initial, 'irrelevant PATH entry split compatible hosts');
    const install = (name) =>
      writeFile(path.join(tools, process.platform === 'win32' ? `${name}.exe` : name), '', {
        mode: 0o755,
      });
    await install('probe-uv');
    const changed = await ticket();
    assert.notEqual(changed, initial);
    await install('nvidia-smi');
    if (process.platform !== 'darwin') assert.notEqual(await ticket(), changed);
  } finally {
    for (const name of Object.keys(process.env)) if (!(name in saved)) delete process.env[name];
    Object.assign(process.env, saved);
  }
}

async function checkShutdownDuringImports() {
  const project = path.join(dir, 'delayed');
  const pkg = path.join(project, 'simple_memory_models');
  await mkdir(pkg, { recursive: true });
  await writeFile(path.join(pkg, '__init__.py'), '');
  await writeFile(
    path.join(pkg, 'worker.py'),
    `from pathlib import Path
import os
import time
Path("pid").write_text(str(os.getpid()))
Path("pid").replace("importing")
time.sleep(60)
`,
  );
  const interpreter =
    process.env.SIMPLE_MEMORY_PROBE_PYTHON?.trim() ||
    (existsSync(config.pythonExecutablePath)
      ? config.pythonExecutablePath
      : process.platform === 'win32'
        ? 'python'
        : 'python3');
  const python = execFileSync(interpreter, ['-c', 'import sys; print(sys.executable)'], {
    encoding: 'utf8',
  }).trim();
  const env = {
    SIMPLE_MEMORY_MODELS: 'enabled',
    SIMPLE_MEMORY_PYTHON: python,
    SIMPLE_MEMORY_PYTHON_PROJECT: project,
    SIMPLE_MEMORY_DB_PATH: path.join(project, 'empty.db'),
  };
  // Connect directly so a disposable negotiation host cannot publish a
  // different worker's PID. The second client still exercises auto negotiation.
  const first = await open(env, 'legacy');
  const second = await open(env);
  assert.equal(first.pid, second.pid);
  const marker = path.join(project, 'importing');
  for (let i = 0; i < 200 && !existsSync(marker); i++) await delay(50);
  assert.ok(existsSync(marker), 'worker never began importing');
  const worker = Number(await readFile(marker, 'utf8'));
  const launcher = (await first.status()).modelLauncherPid;
  assert.ok(
    launcher && worker > 0,
    `Missing import process: launcher=${launcher}, worker=${worker}`,
  );
  process.kill(worker, 0);
  await first.client.close();
  assert.equal((await second.status()).modelLauncherPid, launcher);
  process.kill(worker, 0);
  await second.client.close();
  await Promise.all([waitExited(worker), waitExited(launcher), waitExited(first.pid)]);

  // Hold a real write between SQLite commit and the indexing response. Killing
  // its host must fail the call without repeating a non-idempotent create.
  await writeFile(path.join(pkg, 'worker.py'), 'import sys\nsys.stdin.read()\n');
  const writer = await open(env);
  const observer = await open(env, 'legacy');
  const interrupted = assert.rejects(
    writer.call('memory_create', {
      title: 'Interrupted write',
      content: 'Store exactly once',
      waitForIndex: true,
    }),
    /outcome unknown/i,
  );
  for (let i = 0; i < 100 && !(await observer.status()).memories.total; i++) await delay(50);
  const active = await observer.status();
  assert.equal(active.memories.total, 1);
  assert.equal(active.runningJobs, 1);
  assert.equal(active.pendingJobs, 0);
  const directory = `${env.SIMPLE_MEMORY_DB_PATH}.runtime`;
  const markers = async () =>
    (await readdir(directory)).filter((name) => name.startsWith('server-'));
  const [original] = await markers();
  assert.ok(original?.startsWith(`server-${writer.pid}-`));
  // Another live server must not steal a slow claim, even past the old timeout.
  const db = new DatabaseSync(env.SIMPLE_MEMORY_DB_PATH);
  try {
    db.exec("UPDATE index_jobs SET updated_at=datetime('now','-16 minutes')");
    // Exact recovery statement used by an already connected schema 13 server.
    db.prepare(`UPDATE index_jobs SET status = 'pending', updated_at = ?
      WHERE status = 'running' AND julianday(updated_at) < julianday('now', '-15 minutes')`).run(
      new Date().toISOString(),
    );
    const peer = await open({ ...env, SIMPLE_MEMORY_LOG_LEVEL: 'warn' }, 'legacy');
    assert.notEqual(peer.pid, writer.pid);
    assert.ok((await markers()).includes(original));
    const job = db.prepare('SELECT claim_owner, attempts FROM index_jobs').get();
    assert.equal(job.claim_owner, original);
    assert.equal(job.attempts, 1);
    await peer.client.close();
    await waitExited(peer.pid);
    db.exec("UPDATE index_jobs SET updated_at=datetime('now')");
  } finally {
    db.close();
  }
  process.kill(writer.pid, 'SIGKILL');
  await Promise.all([interrupted, waitExited(writer.pid)]);
  const recovered = await writer.status();
  pendingHosts.add(recovered.serverPid);
  assert.equal((await observer.status()).serverPid, recovered.serverPid);
  assert.equal(recovered.memories.total, 1);
  assert.equal(recovered.runningJobs, 1);
  const [replacement] = await markers();
  assert.ok(replacement?.startsWith(`server-${recovered.serverPid}-`));
  assert.notEqual(replacement, original);
  assert.deepEqual(await markers(), [replacement]);
  const inspection = new DatabaseSync(env.SIMPLE_MEMORY_DB_PATH, { readOnly: true });
  try {
    const job = inspection.prepare('SELECT claim_owner, attempts FROM index_jobs').get();
    assert.equal(job.claim_owner, replacement);
    assert.equal(job.attempts, 2);
  } finally {
    inspection.close();
  }
  await Promise.all([writer.client.close(), observer.client.close()]);
  await waitExited(recovered.serverPid);
  assert.deepEqual(await markers(), []);
  assert.deepEqual(
    (await readdir(directory)).filter((name) => name.startsWith('lease-server-')),
    [],
  );
}

try {
  await checkProvisioningPaths();
  await checkShutdownDuringImports();
  assert.equal(pendingHosts.size, 0, 'Exited hosts must not be checked again during cleanup');
  const owner = await open();
  assert.ok(owner.pid);
  const peers = await Promise.all(Array.from({ length: 4 }, () => open()));
  assert.ok(peers.every((c) => c.pid === owner.pid));
  assert.equal((await owner.status()).modelWorkerStarts, 0);
  const memory = await owner.call('memory_create', {
    title: 'Shared probe',
    content: 'Persistent lighthouse radio',
  });
  const reads = await Promise.all(peers.map((c) => c.call('memory_get', { memoryId: memory.id })));
  assert.ok(reads.every((r) => r.id === memory.id));
  const searches = await Promise.all(
    peers.map((peer) => peer.call('memory_search', { query: 'lighthouse', mode: 'lexical' })),
  );
  assert.ok(searches.every((r) => r.results[0]?.id === memory.id));
  assert.equal((await owner.status()).modelWorkerStarts, 0);
  const key = await readTicket(endpoint);
  const invalid = connect(address(endpoint, key));
  await once(invalid, 'connect');
  try {
    await assert.rejects(authenticate(invalid, randomBytes(32), 'bridge'));
  } finally {
    invalid.destroy();
  }
  assert.equal((await owner.status()).serverPid, owner.pid);

  // An oversized, unterminated frame makes the SDK close its transport.
  // Even with unread data remaining this must release that session's socket.
  const oversized = connect(address(endpoint, key));
  await once(oversized, 'connect');
  await authenticate(oversized, key, 'bridge');
  let sent = 0;
  const closed = new Promise((resolve, reject) => {
    oversized.once('close', resolve);
    oversized.on('error', (error) => {
      if (!['EPIPE', 'ECONNRESET', 'EOF'].includes(error.code)) reject(error);
    });
    oversized.setTimeout(5000, () =>
      reject(new Error(`Oversized connection stalled at ${sent} bytes`)),
    );
  });
  try {
    oversized.resume();
    // The SDK repeatedly copies the accumulated frame as it arrives. Small
    // socket buffers can make delivery itself take several seconds. Bound
    // inactivity while writing and after delivery, not total transfer time.
    const chunk = Buffer.alloc(256 * 1024, 32);
    while (sent < 12 * 1024 * 1024 && !oversized.destroyed) {
      sent += chunk.length;
      await Promise.race([closed, new Promise((resolve) => oversized.write(chunk, resolve))]);
    }
    await closed;
    assert.ok(sent > 10 * 1024 * 1024, 'Connection closed before exceeding the SDK frame limit');
  } finally {
    oversized.destroy();
  }
  assert.equal((await owner.status()).serverPid, owner.pid);

  const other = await open({ SIMPLE_MEMORY_DEVICE: 'cuda:1' });
  assert.ok(other.pid && other.pid !== owner.pid);
  const cache = await open({ XDG_CACHE_HOME: path.join(dir, 'private-cache') });
  assert.ok(cache.pid && cache.pid !== owner.pid);
  await cache.client.close();
  await waitExited(cache.pid);
  for (const name of ['LD_LIBRARY_PATH', 'DYLD_LIBRARY_PATH']) {
    const isolated = await open({ [name]: dir });
    assert.notEqual(isolated.pid, owner.pid);
    await isolated.client.close();
    await waitExited(isolated.pid);
  }
  const reader = await open({
    SIMPLE_MEMORY_ACCESS_MODE: 'fixed',
    SIMPLE_MEMORY_FIXED_PRINCIPAL: 'reader',
    SIMPLE_MEMORY_FIXED_ACCESS: JSON.stringify({ spaces: { default: 'read' } }),
  });
  assert.equal(reader.pid, undefined);
  assert.equal((await reader.call('memory_get', { memoryId: memory.id })).id, memory.id);
  const denied = await reader.client.callTool({
    name: 'memory_create',
    arguments: { title: 'Forbidden', content: 'read only' },
  });
  assert.equal(denied.isError, true);
  await reader.client.close();

  // Terminate only the bridge that started the original host.
  process.kill(owner.transport.pid);
  await delay(150);
  assert.equal((await peers[0].status()).serverPid, owner.pid);
  await Promise.all(peers.map((c) => c.client.close()));
  await waitExited(owner.pid);
  assert.equal((await other.status()).serverPid, other.pid);

  // Kill a scratch host, leaving its discovery ticket behind. An authenticated
  // reconnect must start a fresh host and retain previously committed writes.
  const priorLog = await readFile(endpoint.log);
  // Legacy connects directly. Auto negotiation first runs a disposable SDK
  // probe, which can create and close an extra host and rotate the log again.
  const failed = await open({}, 'legacy');
  assert.deepEqual(await readFile(`${endpoint.log}.previous`), priorLog);
  const modern = await open();
  assert.equal(modern.pid, failed.pid);
  assert.equal(modern.client.getProtocolEra(), 'modern');
  // Lease names identify host lifetimes even when a restart reuses the same PID.
  const markerFor = async (pid) => {
    const markers = await readdir(`${config.databasePath}.runtime`);
    const marker = markers.find((name) => name.startsWith(`server-${pid}-`));
    assert.ok(marker, `Missing lease for host ${pid}`);
    return marker;
  };
  const original = await markerFor(failed.pid);
  process.kill(failed.pid, 'SIGKILL');
  await waitExited(failed.pid);
  const restarted = await Promise.all([open(), open()]);
  assert.notEqual(await markerFor(restarted[0].pid), original);
  assert.equal(restarted[0].pid, restarted[1].pid);
  for (const survivor of [failed, modern]) {
    assert.equal((await survivor.status()).serverPid, restarted[0].pid);
    assert.equal((await survivor.call('memory_get', { memoryId: memory.id })).id, memory.id);
  }
  assert.equal((await restarted[1].call('memory_get', { memoryId: memory.id })).id, memory.id);
  assert.deepEqual(pendingHosts, new Set([other.pid, restarted[0].pid]));
} finally {
  await Promise.allSettled([...clients].map((c) => c.close()));
  await Promise.all([...pendingHosts].map(waitExited));
  await rm(dir, { recursive: true, force: true, maxRetries: 10 });
}
console.log('Shared stdio isolation, launcher exit, crash recovery and shutdown passed.');

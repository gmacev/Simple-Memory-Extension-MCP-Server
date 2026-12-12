import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import timers from 'node:timers/promises';
import { ManagedModelRuntime } from '../dist/models/managed-runtime.js';

async function fixture(t, provision) {
  const dataDir = await mkdtemp(path.join(tmpdir(), 'simple-memory-retries-'));
  t.after(() => rm(dataDir, { recursive: true, force: true }));
  const config = { dataDir, databasePath: path.join(dataDir, 'memory.db') };
  const runtime = new ManagedModelRuntime(config, { warn() {}, info() {} }, provision);
  const controller = new AbortController();
  const backoffs = [];
  t.mock.method(timers, 'setTimeout', async (ms) => {
    if (runtime.status === 'ready') controller.abort();
    else backoffs.push([ms, runtime.status]);
  });
  return { runtime, controller, backoffs };
}

test('provision and warm-up failures remain retryable until indexing is ready', async (t) => {
  let downloads = 0;
  let warmups = 0;
  let upgrades = 0;
  let drains = 0;
  const { runtime, controller, backoffs } = await fixture(t, async () => {
    if (++downloads === 1) throw new Error('interrupted download');
    return { pythonExecutablePath: 'python', pythonProjectPath: 'project' };
  });
  await runtime.run(
    {
      async warmModels() {
        if (++warmups === 1) throw new Error('temporary model outage');
      },
      async upgradeEmbeddingIndex() {
        upgrades++;
        assert.throws(() => runtime.requireReady(), /preparing/u);
      },
      hasPendingIndexWork: () => true,
      async reindexPending() {
        drains++;
        throw new Error('retryable indexing error');
      },
    },
    controller.signal,
  );
  assert.deepEqual(backoffs, [
    [30000, 'preparing'],
    [60000, 'preparing'],
  ]);
  assert.deepEqual([downloads, warmups, upgrades, drains], [2, 2, 1, 1]);
  runtime.requireReady();
});

test('exhausted preparation retries report a terminal failure', async (t) => {
  const { runtime, controller, backoffs } = await fixture(t, async () => {
    throw new Error('offline');
  });
  await runtime.run({}, controller.signal);
  assert.equal(backoffs.length, 2);
  assert.equal(runtime.status, 'failed');
  assert.throws(() => runtime.requireReady(), /failed/u);
});

test('concurrent callers share one provision and reuse its result', async (t) => {
  const provision = t.mock.fn(async () => ({
    pythonExecutablePath: 'python',
    pythonProjectPath: 'project',
  }));
  const { runtime } = await fixture(t, provision);
  await Promise.all([runtime.prepare(), runtime.prepare()]);
  await runtime.prepare();
  assert.equal(provision.mock.callCount(), 1);
  assert.equal(runtime.worker.pythonProjectPath, 'project');
});

test('shutdown during preparation does not retry or report failure', async (t) => {
  const { runtime, controller, backoffs } = await fixture(t, async (_, __, signal) => {
    controller.abort();
    signal.throwIfAborted();
  });
  await runtime.run({}, controller.signal);
  assert.equal(backoffs.length, 0);
  assert.notEqual(runtime.status, 'failed');
});

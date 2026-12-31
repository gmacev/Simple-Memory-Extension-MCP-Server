import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import timers from 'node:timers/promises';
import { createMemoryService } from '../dist/application/create-service.js';
import { MemoryService } from '../dist/application/memory-service.js';
import { loadConfig } from '../dist/config.js';
import { toolOutputSchemas } from '../dist/mcp/output-schemas.js';
import { ManagedModelRuntime } from '../dist/models/managed-runtime.js';
import { ModelWorkerTransport } from '../dist/models/worker-transport.js';

async function fixture(t, provision) {
  const dataDir = await mkdtemp(path.join(tmpdir(), 'simple-memory-retries-'));
  t.after(() => rm(dataDir, { recursive: true, force: true }));
  const config = { dataDir, databasePath: path.join(dataDir, 'memory.db') };
  const runtime = new ManagedModelRuntime(config, { warn() {}, info() {} }, provision);
  const controller = new AbortController();
  const backoffs = [];
  const retries = [];
  t.mock.method(timers, 'setTimeout', async (ms) => {
    if (runtime.status === 'ready') controller.abort();
    else {
      backoffs.push([ms, runtime.status]);
      retries.push(runtime.message);
    }
  });
  return { runtime, controller, backoffs, retries, config };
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
        assert.throws(() => runtime.requireReady(), /checking the semantic index/u);
      },
      async runModelTasks(signal) {
        assert.equal(signal, controller.signal);
        runtime.requireReady();
        drains++;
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
  const { runtime, controller, backoffs, retries } = await fixture(t, async () => {
    throw new Error('offline');
  });
  await runtime.run({}, controller.signal);
  assert.equal(backoffs.length, 2);
  assert.match(retries[0], /Python runtime.*Retrying in 30 seconds/u);
  assert.match(retries[1], /Python runtime.*Retrying in 60 seconds/u);
  assert.equal(runtime.status, 'failed');
  assert.throws(() => runtime.requireReady(), /failed after 3 attempts.*Python runtime/u);
  assert.doesNotMatch(runtime.message, /offline/u);
});

test('release-only updates reuse readiness but always run the index check and model tasks', async (t) => {
  const { config, controller } = await fixture(t);
  const warm = t.mock.fn(async () => {});
  const upgrade = t.mock.fn(async () => {});
  const drain = t.mock.fn(async () => {});
  const service = { warmModels: warm, upgradeEmbeddingIndex: upgrade, runModelTasks: drain };
  const previous = { pythonExecutablePath: 'python', pythonProjectPath: 'original' };
  const updated = {
    ...previous,
    pythonLaunchPath: 'direct-python',
    pythonProjectPath: 'new',
    warmupIdentity: 'original',
  };
  async function launch(paths, settings = {}) {
    const runtime = new ManagedModelRuntime(
      { ...config, ...settings },
      { warn() {}, info() {} },
      async () => paths,
    );
    await runtime.run(service, controller.signal);
    assert.equal(runtime.status, 'ready');
    assert.equal(runtime.message, undefined);
    assert.equal(runtime.worker.pythonProjectPath, paths.pythonProjectPath);
  }
  await launch(previous);
  await launch(updated);
  assert.equal(warm.mock.callCount(), 1);
  assert.equal(upgrade.mock.callCount(), 2);
  assert.equal(drain.mock.callCount(), 2);
  await launch({ ...updated, warmupIdentity: 'changed-code' });
  await launch({ ...updated, pythonExecutablePath: 'changed-environment' });
  await launch(updated, { device: 'cpu' });
  await launch(updated, { embeddingRevision: 'changed-model' });
  await launch(updated, { localFilesOnly: true });
  assert.equal(warm.mock.callCount(), 6);
  for (const name of ['SENTENCE_TRANSFORMERS_HOME', 'TRANSFORMERS_CACHE']) {
    const saved = process.env[name];
    try {
      process.env[name] = path.join(config.dataDir, name);
      await launch(updated);
      await launch(updated);
    } finally {
      if (saved === undefined) delete process.env[name];
      else process.env[name] = saved;
    }
  }
  assert.equal(warm.mock.callCount(), 8);
});

test('managed worker prefers the direct launcher and recovers if it cannot start', async (t) => {
  const project = await mkdtemp(path.join(tmpdir(), 'simple-memory-launch-'));
  t.after(() => rm(project, { recursive: true, force: true }));
  const moduleDir = path.join(project, 'simple_memory_models');
  await mkdir(moduleDir);
  await writeFile(path.join(moduleDir, '__init__.py'), '');
  await writeFile(
    path.join(moduleDir, 'worker.py'),
    `import json, sys
for line in sys.stdin:
    request = json.loads(line)
    print(json.dumps({"id": request["id"], "ok": True, "result": request["operation"]}))
    if request["operation"] == "shutdown":
        break
`,
  );
  const config = { ...loadConfig(), modelsEnabled: true };
  const python =
    process.env.SIMPLE_MEMORY_PROBE_PYTHON?.trim() ||
    (existsSync(config.pythonExecutablePath)
      ? config.pythonExecutablePath
      : process.platform === 'win32'
        ? 'python'
        : 'python3');
  const missing = path.join(project, 'missing-python');
  for (const [direct, original] of [
    [python, missing],
    [missing, python],
  ]) {
    const logger = { debug() {}, info() {}, warn() {} };
    const runtime = new ManagedModelRuntime(config, logger, async () => ({
      pythonExecutablePath: original,
      pythonLaunchPath: direct,
      pythonProjectPath: project,
    }));
    await runtime.prepare();
    const transport = new ModelWorkerTransport(config, logger, false, runtime);
    try {
      assert.equal(await transport.dispatch('health'), 'health');
      assert.equal(transport.processStarts, 1);
    } finally {
      await transport.stop();
    }
  }
});

test('aborted warm-up cannot suppress verification on the next launch', async (t) => {
  const provision = async () => ({ pythonExecutablePath: 'python', pythonProjectPath: 'project' });
  const { config, runtime, controller } = await fixture(t, provision);
  await runtime.run(
    {
      async warmModels() {
        controller.abort();
      },
    },
    controller.signal,
  );
  const next = new ManagedModelRuntime(config, { warn() {}, info() {} }, provision);
  const warmModels = t.mock.fn(async () => {});
  await next.run(
    { warmModels, async upgradeEmbeddingIndex() {}, async runModelTasks() {} },
    new AbortController().signal,
  );
  assert.equal(warmModels.mock.callCount(), 1);
  assert.equal(next.status, 'ready');
});

test('agents receive safe progress in status and quality search through startup and failure', async (t) => {
  const { runtime, config, controller } = await fixture(t, async () => ({
    pythonExecutablePath: 'python',
    pythonProjectPath: 'project',
  }));
  const service = createMemoryService(
    { ...loadConfig(), ...config, modelsEnabled: true, logLevel: 'error' },
    { modelRuntime: runtime },
  );
  try {
    const messages = [];
    const observe = async () => {
      const status = await service.status(false, { administrative: false, includeDetails: true });
      toolOutputSchemas.memory_status.parse(status);
      messages.push(status.modelRuntimeMessage);
    };
    await observe();
    const models = {
      async embedQuery() {
        await observe();
        return [1];
      },
      async embeddingProfile() {
        return { embedding_dimension: 1 };
      },
      async rerank() {
        await observe();
        return [1];
      },
      async health() {
        await observe();
        return {};
      },
    };
    const probe = new MemoryService({ embeddingDimension: 1 }, {}, {}, {}, models, {});
    await runtime.run(
      {
        warmModels: probe.warmModels.bind(probe),
        async upgradeEmbeddingIndex(report) {
          report('private database details', 'updating the semantic index');
          await observe();
          throw new Error('private database error');
        },
      },
      controller.signal,
    );
    assert.equal(runtime.status, 'failed');
    assert.deepEqual(messages, [
      'Simple Memory is preparing the local Python runtime.',
      'Simple Memory is loading the embedding model.',
      'Simple Memory is loading the reranker.',
      'Simple Memory is verifying model runtime health.',
      ...Array(3).fill('Simple Memory is updating the semantic index.'),
    ]);
    const status = await service.status();
    assert.match(
      status.modelRuntimeMessage,
      /failed after 3 attempts.*updating the semantic index/u,
    );
    assert.doesNotMatch(status.modelRuntimeMessage, /private/u);
    const search = await service.search({ mode: 'quality', query: 'example' });
    assert.equal(search.degraded, true);
    assert.equal(
      search.degradationReason,
      `Semantic retrieval and reranking unavailable: ${status.modelRuntimeMessage}`,
    );
  } finally {
    await service.close();
  }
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

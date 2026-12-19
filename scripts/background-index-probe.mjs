import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { createMemoryService } from '../dist/application/create-service.js';
import { loadConfig } from '../dist/config.js';

async function fixture(t) {
  const dataDir = await mkdtemp(path.join(tmpdir(), 'simple-memory-background-'));
  const config = {
    ...loadConfig(),
    dataDir,
    databasePath: path.join(dataDir, 'test.db'),
    modelsEnabled: true,
    logLevel: 'error',
  };
  const service = createMemoryService(config);
  const gates = [];
  const models = service.models;
  t.mock.method(models, 'countTokens', async (texts) => texts.map(() => 7));
  t.mock.method(models, 'embeddingProfile', async () => ({
    embedding_dimension: config.embeddingDimension,
    embedding_model: config.embeddingModel,
    embedding_revision: config.embeddingRevision,
    query_instruction_hash: 'test',
  }));
  t.mock.method(models, 'embedDocuments', async (texts) => {
    const gate = gates.shift();
    if (gate) {
      gate.started.resolve();
      await gate.release.promise;
    }
    return texts.map(() => new Float32Array(config.embeddingDimension).fill(0.01));
  });
  const held = [];
  function hold() {
    const gate = { started: Promise.withResolvers(), release: Promise.withResolvers() };
    held.push(gate);
    gates.push(gate);
    return gate;
  }
  t.after(async () => {
    for (const gate of held) gate.release.resolve();
    await service.close();
    await rm(dataDir, { recursive: true, force: true, maxRetries: 5 });
  });
  const db = service.store.database;
  const count = (table) => db.prepare(`SELECT count(*) n FROM ${table}`).get().n;
  return { service, models, db, hold, count };
}

async function until(predicate) {
  for (let i = 0; i < 200; i++) {
    if (predicate()) return;
    await sleep(5);
  }
  assert.fail('background indexing failed to make progress');
}

test('writes publish lexical results before inference, without stale current vectors', {
  timeout: 5000,
}, async (t) => {
  const { service, models, hold, count } = await fixture(t);
  void service.runIndexWorker();
  const first = hold();
  const input = { content: 'orchard', idempotencyKey: 'one' };
  const created = await service.createMemory(input);
  assert.equal(created.indexStatus, 'pending');
  await first.started.promise;
  assert.equal((await service.createMemory(input)).id, created.id);
  const lookup = (query) => service.search({ mode: 'lexical', query, includeMatch: true });
  assert.equal((await lookup('orchard')).results[0].passageRef, undefined);
  const retry = service.createMemory(input, null, true);
  first.release.resolve();
  assert.equal((await retry).indexStatus, 'ready');
  assert.equal(models.embedDocuments.mock.callCount(), 1);
  assert.ok((await lookup('orchard')).results[0].passageRef);
  assert.equal(count('memory_current_vectors'), 1);
  const second = hold();
  const revision = await service.reviseMemory(
    created.id,
    { content: 'marigold' },
    created.revision.id,
  );
  assert.equal(revision.indexStatus, 'pending');
  assert.equal(service.getMemory(created.id).revision.id, revision.revision.id);
  assert.equal(count('memory_current_vectors'), 0);
  assert.equal(count('memory_vectors'), 1);
  assert.equal((await lookup('orchard')).results.length, 0);
  assert.equal((await lookup('marigold')).results[0].memory.id, created.id);
  await second.started.promise;
  await assert.rejects(
    service.reviseMemory(created.id, { content: 'stale' }, created.revision.id),
    /conflict/,
  );
  const latest = await service.reviseMemory(
    created.id,
    { content: 'goldfinch' },
    revision.revision.id,
    null,
    true,
  );
  assert.equal(latest.indexStatus, 'ready');
  second.release.resolve();
  await until(() => count('memory_vectors') === 3);
  assert.equal(count('memory_current_vectors'), 1);
  assert.equal(count('memory_fts'), 3);
  assert.equal(service.store.segmentsForRevision(revision.revision.id)[0].tokenCount, 7);
  assert.equal(service.getMemory(created.id).revision.id, latest.revision.id);
});

test('the idle worker wakes for writes and recovers jobs that expire after startup', {
  timeout: 5000,
}, async (t) => {
  const { service, db, hold } = await fixture(t);
  const lost = service.store.createMemory({ content: 'lost' });
  const claim = service.store.claimNextPendingRevision();
  void service.runIndexWorker();
  assert.equal(service.store.claimNextPendingRevision(), null);
  db.prepare("UPDATE index_jobs SET updated_at=datetime('now','-16 minutes') WHERE id=?").run(
    claim.id,
  );
  const gate = hold();
  const fresh = await service.createMemory({ content: 'fresh' });
  await gate.started.promise;
  gate.release.resolve();
  await until(() => service.getMemory(fresh.id).indexStatus === 'ready');
  assert.equal(service.getMemory(lost.id).indexStatus, 'ready');
  assert.equal(db.prepare('SELECT attempts FROM index_jobs WHERE id=?').get(claim.id).attempts, 2);
});

test('exact token splits replace provisional passages without duplicate text hits', {
  timeout: 5000,
}, async (t) => {
  const { service, models, count } = await fixture(t);
  const gate = Promise.withResolvers();
  t.after(() => gate.resolve());
  models.countTokens.mock.mockImplementationOnce(async () => {
    await gate.promise;
    return [1300];
  });
  const record = await service.createMemory({ content: 'sunflower pumpkin avocado apricot' });
  await until(() => models.countTokens.mock.callCount() > 0);
  assert.equal(count('memory_fts'), 1);
  const [provisional] = service.store.lexicalCandidates('sunflower', {}, 1);
  assert.ok(provisional);
  gate.resolve();
  await until(() => service.getMemory(record.id).indexStatus === 'ready');
  // A search that was reranking during the split must not issue its old reference.
  assert.equal(service.store.isStablePassage(provisional), false);
  assert.equal(count('memory_fts'), 2);
  assert.equal(count('memory_current_vectors'), 2);
});

test('explicit Python keeps indexing with its configured profile after startup', {
  timeout: 5000,
}, async (t) => {
  const { service } = await fixture(t);
  t.mock.method(service.store, 'acceptsEmbeddingProfile', () => false);
  void service.runIndexWorker();
  await sleep(10);
  const pending = await service.createMemory({ content: 'profile transition' });
  await until(() => service.getMemory(pending.id).indexStatus === 'ready');
});

test('shutdown releases an interrupted claim and preserves lexical text', {
  timeout: 5000,
}, async (t) => {
  const { service, db, hold } = await fixture(t);
  const gate = hold();
  const controller = new AbortController();
  const worker = service.runIndexWorker(controller.signal);
  const pending = await service.createMemory({ content: 'resumable' });
  await gate.started.promise;
  controller.abort();
  gate.release.resolve();
  await worker;
  assert.equal(
    db.prepare('SELECT status FROM index_jobs WHERE revision_id=?').get(pending.revision.id).status,
    'pending',
  );
  assert.equal(service.store.lexicalCandidates('resumable', {}, 1).length, 1);
  await service.reindexPending();
  assert.equal(service.getMemory(pending.id).indexStatus, 'ready');
});

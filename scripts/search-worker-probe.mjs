import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import * as fc from 'fast-check';
import { loadConfig } from '../dist/config.js';
import { createSegments } from '../dist/indexing/projector.js';
import { Logger } from '../dist/logger.js';
import { SearchEngine } from '../dist/retrieval/search-engine.js';
import { configuredEmbeddingProfile, MemoryStore } from '../dist/storage/memory-store.js';
import { SearchWorker } from '../dist/storage/search-worker.js';

const dataDir = mkdtempSync(path.join(tmpdir(), 'simple-memory-search-'));
const databasePath = path.join(dataDir, 'memory.db');
const config = { ...loadConfig(), dataDir, databasePath, modelsEnabled: false };
const logger = new Logger('error');
// Commit a write at an exact handoff without relying on machine speed.
class InterleavedStore extends MemoryStore {
  async readCandidates(request) {
    const rows = await super.readCandidates(request);
    this.afterRead?.(request.kind);
    return rows;
  }
}
const store = new InterleavedStore(config, logger, null, true);
const engine = new SearchEngine(config, store, {}, logger);
const filters = { spaceIds: ['default'] };
const lexical = { kind: 'lexical', query: 'sunflower', filters, limit: 10 };
const reader = store.searchWorker;

function seed(spaceId) {
  const memory = store.createMemory({
    spaceId,
    content: { note: 'Sunflower forecast on 2026-01-08.' },
    tags: ['report'],
  });
  return index(memory);
}

function index(memory) {
  const segments = createSegments({
    ...memory.revision,
    memoryId: memory.id,
    revisionId: memory.revision.id,
    spaceId: memory.spaceId,
  });
  store.indexSegments(memory.revision.id, segments, null, memory.revision.tags);
  return { memory, segments };
}

try {
  store.createSpace({ id: 'other', name: 'Other' });
  const a = seed('default');
  const b = seed('other');
  const exact = await engine.search({ query: a.memory.id });
  assert.equal(exact.results[0].memory.id, a.memory.id);
  assert.equal(reader.worker, undefined);
  const first = await engine.search({ query: 'sunflower', spaceIds: ['default'] });
  assert(first.degraded);
  assert.deepEqual(
    first.results.map((r) => r.memory.id),
    [a.memory.id],
  );
  const started = reader.worker;
  assert(started);

  // Mixed requests must keep both result routing and per-request authorization scope.
  await fc.assert(
    fc.asyncProperty(
      fc.array(
        fc.record({
          space: fc.constantFrom('default', 'other', 'none'),
          kind: fc.constantFrom('lexical', 'phrase'),
          tagged: fc.boolean(),
        }),
        { minLength: 2, maxLength: 12 },
      ),
      async (jobs) => {
        const results = await Promise.all(
          jobs.map(({ space, kind, tagged }) =>
            store.readCandidates({
              ...lexical,
              kind,
              filters: {
                spaceIds: space === 'none' ? [] : [space],
                tags: tagged ? ['other'] : ['REPORT'],
              },
            }),
          ),
        );
        jobs.forEach(({ space, tagged }, i) => {
          const ids = [...new Set(results[i].map((row) => row.memoryId))];
          assert.deepEqual(
            ids,
            space === 'none' || tagged ? [] : [space === 'other' ? b.memory.id : a.memory.id],
          );
        });
      },
    ),
    { numRuns: 25 },
  );

  const temporal = {
    ...lexical,
    kind: 'temporal',
    windows: [{ start: '2026-01-08T00:00:00.000Z', end: '2026-01-09T00:00:00.000Z' }],
  };
  const dated = await reader.read(temporal);
  assert.equal(dated[0].memoryId, a.memory.id);
  store.database.exec('DELETE FROM memory_segment_times; DELETE FROM memory_temporal_revisions');
  assert.equal(await reader.read(temporal), null);
  assert.deepEqual(await store.readCandidates(temporal), dated);
  assert.deepEqual(await reader.read(temporal), dated);

  if (store.vectorAvailable) {
    const modelProfileId = store.ensureModelProfile({
      provider: 'test',
      model: 'test',
      modelRevision: '1',
      dimensions: config.embeddingDimension,
      instructionHash: 'probe',
    });
    const vector = new Float32Array(config.embeddingDimension).fill(0.125);
    for (const { segments } of [a, b])
      store.indexVectors(
        segments,
        segments.map(() => vector),
        modelProfileId,
      );
    const semantic = { kind: 'semantic', vector, filters, limit: 10, modelProfileId };
    const matches = await store.readCandidates(semantic);
    assert(
      matches.length && matches.every((row) => row.memoryId === a.memory.id && row.rankValue === 0),
    );
    await assert.rejects(reader.read({ ...semantic, vector: Float32Array.of(0) }));
    assert.deepEqual(await reader.read(semantic), matches);

    const missing = new SearchWorker({ databasePath, extension: path.join(dataDir, 'missing') });
    try {
      assert.equal((await missing.read(lexical))[0].memoryId, a.memory.id);
      await assert.rejects(missing.read(semantic), /extension unavailable/);
    } finally {
      await missing.close();
    }

    const profile = configuredEmbeddingProfile(config);
    const models = {
      embedQuery: async () => vector,
      embeddingProfile: async () => ({
        embedding_dimension: vector.length,
        embedding_model: profile.model,
        embedding_revision: profile.modelRevision,
        query_instruction_hash: profile.instructionHash,
      }),
    };
    const managed = new SearchEngine({ ...config, modelsEnabled: true }, store, models, logger, {
      requireReady() {},
    });
    store.afterRead = (kind) => {
      if (kind === 'semantic')
        store.prepareEmbeddingGeneration({ ...profile, modelRevision: 'changed' });
    };
    const changed = await managed.search({ query: 'sunflower', mode: 'fast', ...filters });
    store.afterRead = undefined;
    assert.match(changed.degradationReason, /profile changed/);
    assert.equal(changed.results[0].memory.id, a.memory.id);
  }

  // Force a write after selection, before hydration. Explicit history still resolves.
  const [hit] = await reader.read(lexical);
  const previous = { atTime: a.memory.revision.recordedAt };
  const hydrate = (scope) =>
    store.getMemoriesByRevisionIds([hit.revisionId], scope).get(hit.revisionId);
  store.setState(a.memory.id, 'archived');
  assert.equal(hydrate(filters), undefined);
  assert.equal(hydrate({ ...filters, states: ['archived'] }).state, 'archived');
  assert.equal(hydrate(previous).state, 'active');
  store.setState(a.memory.id, 'active');
  let documents;
  const quality = new SearchEngine(
    config,
    store,
    {
      async rerank(_, texts) {
        documents = texts;
        return texts.map(() => 1);
      },
    },
    logger,
  );
  store.afterRead = (kind) => {
    if (kind === 'lexical')
      index(
        store.reviseMemory(
          a.memory.id,
          { mode: 'preserve', content: 'Wheat on 2026-01-08.' },
          hit.revisionId,
        ),
      );
  };
  const mixed = await quality.search({
    query: 'sunflower',
    mode: 'quality',
    timeWindows: temporal.windows,
    ...filters,
  });
  store.afterRead = undefined;
  assert.equal(mixed.results[0].memory.id, a.memory.id);
  assert.equal(mixed.results[0].score.lexicalRank, undefined);
  assert.equal(mixed.results[0].score.temporalRank, 1);
  assert.match(documents[0], /wheat/i);
  assert.doesNotMatch(documents[0], /sunflower/i);
  assert.equal(hydrate(filters), undefined);
  assert.equal(hydrate(previous).revision.id, hit.revisionId);
  assert.deepEqual(await reader.read(lexical), []);
  assert.equal(reader.worker, started);

  // An unexpected exit fails outstanding work, then the next request can start afresh.
  const replacement = new SearchWorker({ databasePath, extension: null });
  try {
    const failed = assert.rejects(replacement.read(lexical), /exited/);
    await replacement.worker.terminate();
    await failed;
    assert.deepEqual(await replacement.read(lexical), []);
  } finally {
    await replacement.close();
  }

  const pending = Array.from({ length: 64 }, () => assert.rejects(reader.read(lexical), /closed/));
  const full = assert.rejects(reader.read(lexical), /queue is full/);
  await Promise.all([...pending, full, reader.close(), reader.close()]);
  await assert.rejects(reader.read(lexical), /closed/);
  assert.equal(reader.worker, undefined);
} finally {
  await store.close();
  rmSync(dataDir, { recursive: true, force: true });
}
console.log(
  'Search worker isolation, visibility, backfill, failure recovery and lifecycle passed.',
);

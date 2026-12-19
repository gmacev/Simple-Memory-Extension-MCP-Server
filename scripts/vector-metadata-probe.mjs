#!/usr/bin/env node
import { deepStrictEqual, throws } from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { loadConfig } from '../dist/config.js';
import { Logger } from '../dist/logger.js';
import { MemoryStore } from '../dist/storage/memory-store.js';

import { transaction } from '../dist/storage/sqlite.js';

const dataDir = mkdtempSync(path.join(tmpdir(), 'simple-memory-vector-metadata-'));
process.env.SIMPLE_MEMORY_DATA_DIR = dataDir;
process.env.SIMPLE_MEMORY_DB_PATH = path.join(dataDir, 'memory.db');
process.env.SIMPLE_MEMORY_MODELS = 'disabled';
process.env.SIMPLE_MEMORY_LOG_LEVEL = 'error';

function assert(condition, message) {
  if (!condition) throw new Error(`Vector metadata probe assertion failed: ${message}`);
}

function segmentFor(memory, text) {
  return {
    id: randomUUID(),
    memoryId: memory.id,
    revisionId: memory.currentRevisionId,
    spaceId: memory.spaceId,
    ordinal: 0,
    path: '$',
    text,
    tokenCount: text.split(/\s+/u).length,
    contentHash: createHash('sha256').update(text).digest('hex'),
  };
}

function checkVisibility(store, config, profileId) {
  const db = store.database;
  const spaceId = 'visibility';
  store.createSpace({ id: spaceId, name: 'Visibility' });
  const create = (content) =>
    store.createMemory({ spaceId, content, kind: 'note', confidence: 0.8, salience: 0.9 });
  const first = create('first');
  const second = create('second');
  const pending = create('pending');
  const vector = new Float32Array(config.embeddingDimension).fill(0.125);
  const hits = (state) =>
    store
      .semanticCandidates(
        vector,
        {
          spaceIds: [spaceId],
          states: [state],
          kinds: ['note'],
          minConfidence: 0.7,
          minSalience: 0.8,
        },
        10,
        profileId,
      )
      .map((row) => row.memoryId)
      .sort();
  const segments = [first, second, pending].map((memory) => {
    const parts = [0, 1].map((ordinal) => ({
      ...segmentFor(memory, `segment ${ordinal}`),
      ordinal,
    }));
    store.indexSegments(memory.currentRevisionId, parts, null, []);
    return parts;
  });
  const index = (parts) =>
    store.indexVectors(
      parts,
      parts.map(() => vector),
      profileId,
    );
  index(segments[0]);
  index(segments[1]);
  const history = () => db.prepare('SELECT * FROM memory_vectors ORDER BY segment_id').all();
  const current = () =>
    db.prepare('SELECT * FROM memory_current_vectors ORDER BY segment_id').all();
  const before = current();
  const originalHistory = history();
  const both = [first.id, first.id, second.id, second.id].sort();
  deepStrictEqual(hits('active'), both);

  // Roll back changes in both state columns, including a multi-segment write.
  throws(
    () =>
      transaction(db, () => {
        store.setState(first.id, 'archived');
        store.deleteSpace(spaceId);
        throw new Error('forced rollback');
      }),
    /forced rollback/,
  );
  deepStrictEqual(current(), before);
  deepStrictEqual(hits('active'), both);

  store.setState(first.id, 'archived');
  deepStrictEqual(hits('active'), [second.id, second.id]);
  deepStrictEqual(hits('archived'), [first.id, first.id]);
  store.setState(pending.id, 'archived');
  store.deleteSpace(spaceId);
  deepStrictEqual(
    current(),
    before.map((row) => {
      if (row.space_id === spaceId) {
        row.space_state = 'deleted';
        if (row.memory_id === first.id) row.memory_state = 'archived';
      }
      return row;
    }),
  );
  deepStrictEqual(history(), originalHistory);
  // An in-flight job must pick up the latest visibility on insert.
  index(segments[2]);
  deepStrictEqual(hits('active'), []);
  deepStrictEqual(hits('archived'), []);
  // Simulate stale visibility left by a previous session without vector support.
  db.prepare("UPDATE memory_current_vectors SET memory_state = 'active' WHERE segment_id = ?").run(
    segments[0][0].id,
  );
  store.restoreSpace(spaceId);
  deepStrictEqual(hits('active'), [second.id, second.id]);
  deepStrictEqual(hits('archived'), [first.id, first.id, pending.id, pending.id].sort());
  store.setState(first.id, 'active');
  store.mergeMemories({
    canonicalMemoryId: second.id,
    expectedCanonicalRevisionId: second.currentRevisionId,
    duplicates: [first, pending].map((m) => ({
      memoryId: m.id,
      expectedRevisionId: m.currentRevisionId,
    })),
  });
  deepStrictEqual(hits('active'), [second.id, second.id]);
  for (const row of current().filter((row) => row.space_id === spaceId)) {
    assert(row.space_state === 'active', 'space visibility restored');
    assert(
      row.memory_state === (row.memory_id === second.id ? 'active' : 'archived'),
      'only duplicates archived',
    );
  }
}

function run() {
  const config = loadConfig();
  const store = new MemoryStore(config, new Logger('error'));
  try {
    assert(store.vectorAvailable, 'sqlite-vec should be available');
    const profileId = store.ensureModelProfile({
      provider: 'probe',
      model: 'probe',
      modelRevision: '1',
      dimensions: config.embeddingDimension,
      instructionHash: 'probe',
    });
    const fixtures = [
      store.createMemory({ content: 'No confidence or salience values.' }),
      store.createMemory({
        content: 'Integer-valued confidence and salience.',
        confidence: 1,
        salience: 1,
      }),
    ];

    for (const memory of fixtures) {
      const segment = segmentFor(memory, String(memory.revision.content));
      store.indexSegments(memory.currentRevisionId, [segment], null, []);
      store.indexVectors([segment], [new Array(config.embeddingDimension).fill(0)], profileId);
      assert(store.setState(memory.id, 'archived').state === 'archived', 'archive should succeed');
      assert(store.setState(memory.id, 'active').state === 'active', 'restore should succeed');
    }

    checkVisibility(store, config, profileId);
    return { status: 'ok', fixtures: fixtures.length, vectorAvailable: store.vectorAvailable };
  } finally {
    store.close();
  }
}

let outcome;
try {
  outcome = run();
} finally {
  rmSync(dataDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 250 });
}
process.stdout.write(`${JSON.stringify(outcome)}\n`);

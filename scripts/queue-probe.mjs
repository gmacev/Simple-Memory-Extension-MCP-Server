#!/usr/bin/env node
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { loadConfig } from '../dist/config.js';
import { Indexer } from '../dist/indexing/indexer.js';
import { Logger } from '../dist/logger.js';
import { InferenceQueueTimeoutError } from '../dist/models/inference-errors.js';
import { MemoryStore } from '../dist/storage/memory-store.js';

const dataDir = mkdtempSync(path.join(tmpdir(), 'simple-memory-queue-'));
process.env.SIMPLE_MEMORY_DATA_DIR = dataDir;
process.env.SIMPLE_MEMORY_MODELS = 'disabled';
process.env.SIMPLE_MEMORY_LOG_LEVEL = 'error';

function assert(condition, message) {
  if (!condition) throw new Error(`Queue probe assertion failed: ${message}`);
}

function run() {
  const config = loadConfig();
  const logger = new Logger('error');
  const first = new MemoryStore(config, logger);
  const second = new MemoryStore(config, logger);
  let third;
  let fourth;
  let inspection;
  try {
    const memory = first.createMemory({
      title: 'Durable queue probe',
      content: 'This pending revision exists only to test atomic queue leases.',
    });
    const claimedByFirst = first.claimNextPendingRevision();
    assert(
      claimedByFirst?.revisionId === memory.currentRevisionId,
      'first connection should claim the job',
    );
    assert(
      second.claimNextPendingRevision() === null,
      'second connection must not steal a live job',
    );
    assert(first.queueAllCurrentForReindex() === 0, 'running job must not be duplicated');

    first.close();
    second.close();

    inspection = new DatabaseSync(config.databasePath);
    inspection
      .prepare(
        "UPDATE index_jobs SET updated_at = '2000-01-01T00:00:00.000Z' WHERE status = 'running'",
      )
      .run();
    inspection.close();
    inspection = undefined;

    third = new MemoryStore(config, logger);
    const recovered = third.claimNextPendingRevision();
    assert(
      recovered?.revisionId === memory.currentRevisionId,
      'stale running job should be recovered and claimed',
    );
    third.markIndexStatus(recovered.revisionId, 'lexical-only', undefined, {
      id: recovered.id,
      status: 'complete',
    });
    assert(third.claimNextPendingRevision() === null, 'completed job must leave no pending work');
    assert(
      third.queueAllCurrentForReindex() === 1,
      'explicit reindex should queue completed work once',
    );
    assert(
      third.queueAllCurrentForReindex() === 0,
      'second reindex request must not duplicate pending work',
    );
    const explicitClaim = third.claimNextPendingRevision();
    assert(
      explicitClaim?.revisionId === memory.currentRevisionId,
      'explicitly queued revision should be claimable',
    );

    inspection = new DatabaseSync(config.databasePath, { readOnly: true });
    const jobs = inspection
      .prepare('SELECT status, attempts FROM index_jobs ORDER BY created_at, id')
      .all();
    assert(jobs.length === 2, 'one original and one explicit reindex job should exist');
    assert(jobs[0]?.status === 'complete', 'recovered original job should complete');
    assert(jobs[0]?.attempts === 2, 'recovered original job should record both claims');
    assert(jobs[1]?.status === 'running', 'explicit reindex claim should hold a live lease');
    assert(jobs[1]?.attempts === 1, 'explicit reindex should have one claim attempt');
    inspection.close();
    inspection = undefined;

    third.close();
    third = undefined;
    fourth = new MemoryStore(config, logger);
    assert(
      fourth.claimNextPendingRevision() === null,
      'fresh live lease must survive another open',
    );

    return { ok: true, jobs };
  } finally {
    if (inspection) inspection.close();
    try {
      first.close();
    } catch {}
    try {
      second.close();
    } catch {}
    try {
      third?.close();
    } catch {}
    try {
      fourth?.close();
    } catch {}
  }
}

async function probeRetries() {
  const config = {
    ...loadConfig(),
    databasePath: path.join(dataDir, 'retry.db'),
    modelsEnabled: true,
  };
  const logger = new Logger('error');
  let store = new MemoryStore(config, logger);
  const db = new DatabaseSync(config.databasePath);
  const age = db.prepare(
    "UPDATE index_jobs SET updated_at = datetime('now', ?) WHERE revision_id = ?",
  );
  try {
    const { currentRevisionId: id } = store.createMemory({ content: 'Keep this searchable.' });
    const models = {
      countTokens: async (texts) => texts.map(() => 4),
      embedDocuments: async () => {
        throw new InferenceQueueTimeoutError();
      },
    };
    const indexer = new Indexer(config, store, models, logger);
    const lexical = await indexer.indexRevision(id);
    assert(lexical.indexStatus === 'lexical-only', 'timeout must preserve lexical fallback');
    assert(
      !store.hasPendingOrdinaryIndexJobs() && !store.claimNextPendingRevision(),
      'no immediate retry',
    );
    age.run('-45 seconds', id);
    assert(store.hasPendingOrdinaryIndexJobs(), 'first retry must become available');
    await indexer.indexPending();
    age.run('-45 seconds', id);
    assert(!store.claimNextPendingRevision(), 'second retry needs longer backoff');
    age.run('-3 minutes', id);
    await indexer.indexPending();
    age.run('-1 day', id);
    const old = store.createMemory({ content: 'Older release timeout' });
    const permanent = store.createMemory({ content: 'Permanent failure' });
    for (const [memory, error] of [
      [old, 'InferenceQueueTimeoutError: queue timeout'],
      [permanent, 'Error: invalid dimension'],
    ]) {
      db.prepare("UPDATE memories SET index_status = 'lexical-only' WHERE id = ?").run(memory.id);
      db.prepare(
        "UPDATE index_jobs SET status = 'complete', attempts = 1, error = ? WHERE revision_id = ?",
      ).run(error, memory.currentRevisionId);
      age.run('-1 day', memory.currentRevisionId);
    }
    store.close();
    store = new MemoryStore(config, logger);
    assert(
      store.claimNextPendingRevision()?.revisionId === old.currentRevisionId,
      'recover the legacy timeout on open',
    );
    assert(
      !store.claimNextPendingRevision(),
      'exhausted and permanent failures must stay terminal',
    );
  } finally {
    db.close();
    store.close();
  }
}

let outcome;
try {
  outcome = run();
  await probeRetries();
} finally {
  rmSync(dataDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 250 });
}
process.stdout.write(`${JSON.stringify(outcome, null, 2)}\n`);

import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { loadConfig } from '../dist/config.js';
import { Logger } from '../dist/logger.js';
import { MemoryStore } from '../dist/storage/memory-store.js';
import { transaction } from '../dist/storage/sqlite.js';

const dataDir = mkdtempSync(path.join(tmpdir(), 'simple-memory-transaction-'));
const config = {
  ...loadConfig(),
  dataDir,
  databasePath: path.join(dataDir, 'fixture.db'),
  modelsEnabled: false,
};
const store = new MemoryStore(config, new Logger('error'));
try {
  const db = store.database;
  const initial = store.createMemory({
    content: { note: 'original' },
    logicalKey: 'original',
    tags: ['rollback'],
    sources: [{ label: 'first' }],
  });
  const revisions = store.retainedRevisionCount();
  // A late failure must not publish the new head or leave an incomplete revision.
  db.exec(
    "CREATE TEMP TRIGGER fail_job BEFORE INSERT ON index_jobs BEGIN SELECT RAISE(ABORT, 'job unavailable'); END",
  );
  const revise = () =>
    store.reviseMemory(initial.id, { mode: 'preserve', content: 'new' }, initial.revision.id);
  assert.throws(revise, /job unavailable/);
  // Catching an inner failure must preserve earlier work in the outer transaction.
  transaction(db, () => {
    store.createSpace({ id: 'keep', name: 'Keep' });
    assert.throws(revise, /job unavailable/);
  });
  db.exec('DROP TRIGGER fail_job');
  assert.equal(store.spaceState('keep'), 'active');
  assert.equal(store.retainedRevisionCount(), revisions);
  assert.deepEqual(store.getMemory(initial.id), initial);
  const before = store.status();

  // Every participating module must observe the same uncommitted changes and rollback.
  assert.throws(
    () =>
      transaction(db, () => {
        store.createSpace({ id: 'trial', name: 'Trial' });
        const child = store.createMemory({ spaceId: 'trial', content: 'test' });
        const link = store.createLink({
          fromMemoryId: initial.id,
          toMemoryId: child.id,
          relation: 'related',
        });
        assert.deepEqual(store.linkSpaceIds(link.id), {
          fromSpaceId: 'default',
          toSpaceId: 'trial',
        });
        const other = store.createMemory({ content: 'duplicate' });
        store.mergeMemories({
          canonicalMemoryId: initial.id,
          expectedCanonicalRevisionId: initial.revision.id,
          duplicates: [{ memoryId: other.id, expectedRevisionId: other.revision.id }],
        });
        assert.equal(store.getMemory(other.id).canonicalMemoryId, initial.id);
        assert.equal(store.getMemory(initial.id).mergedMemoryCount, 1);
        throw new Error('rollback probe');
      }),
    /rollback probe/,
  );
  assert.equal(store.spaceState('trial'), null);
  assert.deepEqual(store.getMemory(initial.id), initial);
  assert.deepEqual(store.status(), before);
  assert.deepEqual(db.prepare('PRAGMA foreign_key_check').all(), []);
} finally {
  await store.close();
  rmSync(dataDir, { recursive: true, force: true });
}
console.log('Storage transaction and rollback probe passed.');

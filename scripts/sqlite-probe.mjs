#!/usr/bin/env node
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { withDatabaseMaintenance } from '../dist/operations/database-runtime.js';
import { loadVectorExtension, openDatabase, transaction } from '../dist/storage/sqlite.js';

const script = fileURLToPath(import.meta.url);

function exerciseSharedDatabase(filename, label, expected) {
  const db = openDatabase(filename);
  try {
    loadVectorExtension(db);
    db.exec(`CREATE TABLE IF NOT EXISTS versions (label TEXT);
      CREATE VIRTUAL TABLE IF NOT EXISTS docs USING fts5(body);
      CREATE VIRTUAL TABLE IF NOT EXISTS vectors USING vec0(id INTEGER PRIMARY KEY, embedding float[3]);`);
    assert.equal(db.prepare('SELECT count(*) AS n FROM versions').get().n, expected);
    assert.equal(
      db.prepare("SELECT count(*) AS n FROM docs WHERE docs MATCH 'sqlite'").get().n,
      expected,
    );
    const vector = new Float32Array([1, 2, 3]);
    const bytes = new Uint8Array(vector.buffer);
    if (expected) {
      assert.equal(
        db.prepare('SELECT distance FROM vectors WHERE embedding MATCH ? AND k = ?').get(bytes, 1n)
          .distance,
        0,
      );
    }
    db.prepare('INSERT INTO versions VALUES (?)').run(label);
    db.prepare('INSERT INTO docs VALUES (?)').run(`sqlite ${label}`);
    db.prepare('INSERT INTO vectors (id, embedding) VALUES (CAST(? AS INTEGER), ?)').run(
      expected + 1,
      bytes,
    );
  } finally {
    db.close();
  }
}

function probeTransactions(filename) {
  const db = openDatabase(filename);
  const other = openDatabase(filename);
  try {
    db.exec(
      'PRAGMA journal_mode = WAL; CREATE TABLE items (value INTEGER); INSERT INTO items VALUES (1)',
    );
    const values = () =>
      db
        .prepare('SELECT value FROM items ORDER BY value')
        .all()
        .map((row) => row.value);
    transaction(
      db,
      () => {
        assert.deepEqual(values(), [1]); // Establish the outer read snapshot.
        other.exec('INSERT INTO items VALUES (2)');
        transaction(db, () => assert.deepEqual(values(), [1]));
      },
      'DEFERRED',
    );
    assert.deepEqual(values(), [1, 2]);
    transaction(db, () => {
      db.exec('INSERT INTO items VALUES (3)');
      assert.throws(
        () =>
          transaction(db, () => {
            db.exec('INSERT INTO items VALUES (4)');
            throw new Error('inner');
          }),
        /inner/,
      );
    });
    assert.throws(
      () =>
        transaction(db, () => {
          transaction(db, () => db.exec('INSERT INTO items VALUES (5)'));
          throw new Error('outer');
        }),
      /outer/,
    );
    assert.deepEqual(values(), [1, 2, 3]);
  } finally {
    other.close();
    db.close();
  }
}

async function probeMaintenance(filename) {
  const entered = Promise.withResolvers();
  const hold = Promise.withResolvers();
  const first = withDatabaseMaintenance(filename, 'schema', async () => {
    entered.resolve();
    await hold.promise;
  });
  await entered.promise;
  let secondEntered = false;
  const second = withDatabaseMaintenance(
    filename,
    'schema',
    () => {
      secondEntered = true;
    },
    AbortSignal.timeout(5000),
  );
  try {
    await delay(350);
    assert.equal(secondEntered, false, 'maintenance operations must serialize');
  } finally {
    hold.resolve();
    await Promise.all([first, second]);
  }
  assert.equal(secondEntered, true, 'waiting maintenance must recover after release');
  await assert.rejects(
    withDatabaseMaintenance(filename, 'schema', () => {
      throw new Error('failure');
    }),
    /failure/,
  );
  await withDatabaseMaintenance(filename, 'schema', () => {});
}

async function probeDriver(directory) {
  probeTransactions(path.join(directory, `transactions-${process.pid}.db`));
  await probeMaintenance(path.join(directory, `maintenance-${process.pid}.db`));
}

if (process.argv[2] === '--shared-worker') {
  await probeDriver(path.dirname(process.argv[3]));
  exerciseSharedDatabase(process.argv[3], process.argv[4], Number(process.argv[5]));
} else {
  const directory = mkdtempSync(path.join(tmpdir(), 'simple-memory-sqlite-'));
  try {
    await probeDriver(directory);
    const shared = path.join(directory, 'shared.db');
    exerciseSharedDatabase(shared, 'primary', 0);
    const otherNode = process.env.SIMPLE_MEMORY_OTHER_NODE;
    if (otherNode) {
      const child = spawnSync(otherNode, [script, '--shared-worker', shared, 'other', '1'], {
        encoding: 'utf8',
        timeout: 10000,
      });
      if (child.error) throw child.error;
      assert.equal(child.status, 0, `other Node failed: ${child.stderr}`);
      exerciseSharedDatabase(shared, 'primary-again', 2);
    }
    process.stdout.write(
      `${JSON.stringify({ ok: true, nestedTransactions: true, maintenanceLock: true, crossVersion: Boolean(otherNode) })}\n`,
    );
  } finally {
    rmSync(directory, { recursive: true, force: true, maxRetries: 5, retryDelay: 250 });
  }
}

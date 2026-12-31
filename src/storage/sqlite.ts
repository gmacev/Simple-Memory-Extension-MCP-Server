import { createHash, randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import * as sqliteVec from 'sqlite-vec';

let vectorExtension: string | undefined;

function stageBinary(source: string, directory: string): string {
  const contents = readFileSync(source);
  const hash = createHash('sha256').update(contents).digest('hex').slice(0, 24);
  const targetDir = path.join(directory, hash);
  const destination = path.join(targetDir, path.basename(source));
  if (!existsSync(destination)) {
    mkdirSync(targetDir, { recursive: true });
    const temporary = path.join(targetDir, randomUUID());
    try {
      writeFileSync(temporary, contents, { flag: 'wx' });
      if (!existsSync(destination)) renameSync(temporary, destination);
    } catch (error) {
      if (!existsSync(destination)) throw error;
    } finally {
      rmSync(temporary, { force: true });
    }
  }
  return destination;
}

export function prepareSqliteBinaries(dataDir: string): void {
  if (process.platform !== 'win32') return;
  // Windows locks loaded DLLs. Load from the data directory so npm can replace
  // the cached package while another MCP client is still running.
  const directory = path.join(dataDir, 'native');
  // Preserve the application’s existing lexical-only behavior where
  // sqlite-vec does not publish an artifact for the platform.
  let sourceExtension: string;
  try {
    sourceExtension = sqliteVec.getLoadablePath();
  } catch {
    return;
  }
  vectorExtension = stageBinary(sourceExtension, directory);
}

export function openDatabase(filename: string, options: { readOnly?: boolean } = {}): DatabaseSync {
  const db = new DatabaseSync(filename, { ...options, allowExtension: true });
  db.exec('PRAGMA busy_timeout = 5000');
  return db;
}

export function loadVectorExtension(database: DatabaseSync, extension?: string): string {
  try {
    const filename = extension ?? vectorExtension ?? sqliteVec.getLoadablePath();
    database.loadExtension(filename);
    return filename;
  } finally {
    database.enableLoadExtension(false);
  }
}

// Nested writes (e.g. creating vector tables during a rebuild) share the outer commit.
export function transaction<T>(
  database: DatabaseSync,
  run: () => T,
  mode: 'IMMEDIATE' | 'DEFERRED' = 'IMMEDIATE',
): T {
  const nested = database.isTransaction;
  database.exec(nested ? 'SAVEPOINT nested_write' : `BEGIN ${mode}`);
  try {
    const result = run();
    database.exec(nested ? 'RELEASE nested_write' : 'COMMIT');
    return result;
  } catch (error) {
    if (database.isTransaction) {
      database.exec(nested ? 'ROLLBACK TO nested_write; RELEASE nested_write' : 'ROLLBACK');
    }
    throw error;
  }
}

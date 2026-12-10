import { createHash, randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import Database from 'better-sqlite3';
import * as sqliteVec from 'sqlite-vec';

let nativeBinding: string | undefined;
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
  const require = createRequire(import.meta.url);
  const dependency = path.dirname(require.resolve('better-sqlite3/package.json'));
  const source = path.join(dependency, 'build', 'Release', 'better_sqlite3.node');
  if (!existsSync(source)) {
    throw new Error(
      'The better-sqlite3 native binary is missing. Launch Simple Memory with the npm arguments in its installation guide.',
    );
  }
  nativeBinding = stageBinary(source, directory);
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

export function openDatabase(filename: string, options: Database.Options = {}): Database.Database {
  return new Database(filename, { ...options, ...(nativeBinding ? { nativeBinding } : {}) });
}

export function loadVectorExtension(database: Database.Database): void {
  if (vectorExtension) database.loadExtension(vectorExtension);
  else sqliteVec.load(database);
}

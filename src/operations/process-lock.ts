import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';

// A dedicated SQLite file gives us a cross-process lock released even on a crash.
// Never hold a transaction on the memory database while waiting for downloads.
export async function withProcessLock<T>(
  filename: string,
  run: () => T | Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  await mkdir(path.dirname(filename), { recursive: true });
  const lock = new DatabaseSync(filename);
  try {
    while (true) {
      signal?.throwIfAborted();
      try {
        lock.exec('BEGIN IMMEDIATE');
        break;
      } catch (error) {
        // SQLITE_BUSY means another process still owns the write lock.
        if (!(error instanceof Error && 'errcode' in error && error.errcode === 5)) {
          throw error;
        }
        await delay(250, undefined, { signal });
      }
    }
    return await run();
  } finally {
    lock.close();
  }
}

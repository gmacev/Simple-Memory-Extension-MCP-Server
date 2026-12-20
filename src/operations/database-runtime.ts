import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, realpathSync, statSync } from 'node:fs';
import { mkdir, open, readdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { promisify } from 'node:util';
import { gt } from 'semver';
import { withProcessLock } from './process-lock.js';

export interface DatabaseRuntimeLease {
  release(): Promise<void>;
}

function runtimeDirectory(databasePath: string): string {
  // File symlinks share SQLite rows and must also share the same leases.
  try {
    return `${realpathSync.native(databasePath)}.runtime`;
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
    return `${path.resolve(databasePath)}.runtime`;
  }
}

function embeddingReleaseMarker(databasePath: string): string {
  return path.join(runtimeDirectory(databasePath), 'embedding-release');
}

export async function resetEmbeddingRelease(databasePath: string): Promise<void> {
  await rm(embeddingReleaseMarker(databasePath), { force: true });
}

export function withDatabaseMaintenance<T>(
  databasePath: string,
  operation: 'schema' | 'embedding',
  run: () => T | Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  return withProcessLock(
    path.join(runtimeDirectory(databasePath), `${operation}.sqlite`),
    run,
    signal,
  );
}

export async function withEmbeddingUpgrade<T>(
  databasePath: string,
  releaseVersion: string,
  run: () => T | Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  return withDatabaseMaintenance(
    databasePath,
    'embedding',
    async () => {
      const marker = embeddingReleaseMarker(databasePath);
      let previous: string | undefined;
      try {
        previous = (await readFile(marker, 'utf8')).trim();
      } catch (error) {
        if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      }
      if (previous && gt(previous, releaseVersion)) {
        throw new Error(`Simple Memory ${previous} already manages this database's semantic index`);
      }
      if (previous !== releaseVersion) {
        const temporary = `${marker}-${randomUUID()}.tmp`;
        try {
          await writeFile(temporary, releaseVersion, { flag: 'wx' });
          await rename(temporary, marker);
        } finally {
          await rm(temporary, { force: true });
        }
      }
      return run();
    },
    signal,
  );
}

function processExists(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // Lack of permission (or an unexpected OS error) is not evidence of death.
    return !(error instanceof Error && 'code' in error && error.code === 'ESRCH');
  }
}

const exec = promisify(execFile);

// Only use OS-recorded wall-clock creation times. In particular, Linux ps
// reconstructs start time from uptime and the current clock. A clock change
// could make the real owner look newer than its marker.
async function processCreatedAt(pid: number): Promise<number | null> {
  const options = { timeout: 3000, windowsHide: true, encoding: 'utf8' as const };
  if (process.platform === 'win32') {
    const root = process.env.SystemRoot;
    if (!root || !path.isAbsolute(root)) return null;
    const shell = path.join(root, 'System32/WindowsPowerShell/v1.0/powershell.exe');
    const { stdout } = await exec(
      shell,
      [
        '-NoProfile',
        '-NonInteractive',
        '-Command',
        `[DateTimeOffset]::new([Diagnostics.Process]::GetProcessById(${String(pid)}).StartTime).ToUnixTimeMilliseconds()`,
      ],
      options,
    );
    return Number(stdout.trim());
  }
  if (process.platform === 'darwin') {
    const { stdout } = await exec('/bin/ps', ['-p', String(pid), '-o', 'lstart='], {
      ...options,
      env: { LC_ALL: 'C', TZ: 'UTC' },
    });
    return Date.parse(`${stdout.trim()} UTC`);
  }
  return null;
}

// Legacy servers have only a PID and timestamp. Consult the OS only on
// restore, never on the normal MCP startup or job polling paths.
async function legacyOwnerReplaced(marker: string, pid: number): Promise<boolean> {
  try {
    const data = JSON.parse(await readFile(marker, 'utf8')) as {
      pid?: unknown;
      startedAt?: unknown;
    };
    if (data.pid !== pid || typeof data.startedAt !== 'string') return false;
    const created = Date.parse(data.startedAt);
    if (!Number.isFinite(created) || new Date(created).toISOString() !== data.startedAt)
      return false;
    // Allow for rounding and small wall clock corrections.
    const threshold = Math.max(created, statSync(marker).mtimeMs) + 60_000;
    if (threshold >= Date.now()) return false;
    const start = await processCreatedAt(pid);
    return (
      start !== null && Number.isSafeInteger(start) && start <= Date.now() && start > threshold
    );
  } catch {
    // Incomplete marker, permission denied or missing tool. Keep blocking restore.
    return false;
  }
}

async function liveRestoreLock(file: string): Promise<boolean> {
  try {
    const parsed = JSON.parse(await readFile(file, 'utf8')) as { pid?: unknown };
    const pid = typeof parsed.pid === 'number' ? parsed.pid : Number.NaN;
    if (Number.isSafeInteger(pid) && pid > 0 && processExists(pid)) return true;
    await rm(file, { force: true });
    return false;
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return false;
    // A lock that cannot yet be read is safer to treat as live. The restore
    // process may still be finishing its atomic marker write.
    return true;
  }
}

const serverMarker = /^server-([1-9]\d*)-[a-f0-9-]{36}(-v2)?\.json$/;

function leaseLockPath(marker: string): string {
  return path.join(path.dirname(marker), `lease-${path.basename(marker, '.json')}.sqlite`);
}

// Keep the JSON marker for older restore clients. An exclusive lock on a
// separate file identifies this specific lifetime even when a PID is reused.
function leaseEnded(marker: string): boolean {
  let probe: DatabaseSync | undefined;
  try {
    const filename = leaseLockPath(marker);
    statSync(filename);
    probe = new DatabaseSync(filename, { readOnly: true });
    probe.exec('PRAGMA schema_version');
    return true;
  } catch (error) {
    // Busy, permission denied and ambiguous failures are not evidence of death.
    return error instanceof Error && 'code' in error && error.code === 'ENOENT';
  } finally {
    probe?.close();
  }
}

export function serverLeaseEnded(databasePath: string, owner: string): boolean {
  return (
    Boolean(serverMarker.exec(owner)?.[2]) &&
    leaseEnded(path.join(runtimeDirectory(databasePath), owner))
  );
}

async function removeLease(marker: string): Promise<void> {
  const lock = leaseLockPath(marker);
  await rm(lock, { force: true });
  await rm(`${lock}-journal`, { force: true });
  await rm(marker, { force: true });
}

async function activeServerPids(directory: string, restoring = false): Promise<number[]> {
  const entries = await readdir(directory).catch((error: unknown) => {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return [];
    throw error;
  });
  const active: number[] = [];
  const files = new Set(entries);
  for (const entry of entries) {
    // v3.17.2 could leave just the rollback journal after crash recovery.
    if (/^lease-server-[1-9]\d*-[a-f0-9-]{36}-v2\.sqlite-journal$/.test(entry)) {
      const lock = entry.slice(0, -'-journal'.length);
      if (!files.has(lock) && !existsSync(path.join(directory, lock))) {
        await rm(path.join(directory, entry), { force: true });
      }
      continue;
    }
    // A crash before publishing the marker may leave only the lock file.
    // Never unlink a file between its creation and BEGIN EXCLUSIVE.
    if (entry.startsWith('lease-') && entry.endsWith('.sqlite')) {
      const owner = `${entry.slice('lease-'.length, -'.sqlite'.length)}.json`;
      const match = serverMarker.exec(owner);
      if (
        match?.[2] &&
        !files.has(owner) &&
        !processExists(Number(match[1])) &&
        leaseEnded(path.join(directory, owner))
      ) {
        await removeLease(path.join(directory, owner));
      }
      continue;
    }
    // The filename is valid from open('wx') onward, even while an older
    // server is still writing its JSON. Never delete a partially written live lease.
    const match = serverMarker.exec(entry);
    if (!match) continue;
    const pid = Number(match[1]);
    const marker = path.join(directory, entry);
    const live = match[2]
      ? !leaseEnded(marker)
      : processExists(pid) && !(restoring && (await legacyOwnerReplaced(marker, pid)));
    if (live) active.push(pid);
    else await removeLease(marker);
  }
  return [...new Set(active)].sort((left, right) => left - right);
}

export async function acquireDatabaseServerLease(
  databasePath: string,
): Promise<DatabaseRuntimeLease & { owner: string }> {
  const directory = runtimeDirectory(databasePath);
  const restoreLock = path.join(directory, 'restore.lock');
  await mkdir(directory, { recursive: true });
  if (await liveRestoreLock(restoreLock)) {
    throw new Error('Database restore is in progress; Simple Memory cannot start');
  }
  await activeServerPids(directory);
  const owner = `server-${String(process.pid)}-${randomUUID()}-v2.json`;
  const marker = path.join(directory, owner);
  const lock = new DatabaseSync(leaseLockPath(marker));
  try {
    // This disposable file holds only a lock. No database payload needs rollback.
    lock.exec('PRAGMA journal_mode=MEMORY; BEGIN EXCLUSIVE');
    await writeFile(
      marker,
      JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() }),
      { flag: 'wx' },
    );
    if (await liveRestoreLock(restoreLock)) {
      throw new Error(
        'Database restore began while Simple Memory was starting; retry after restore',
      );
    }
  } catch (error) {
    lock.close();
    await removeLease(marker);
    throw error;
  }
  let released = false;
  return {
    owner,
    release: async () => {
      if (released) return;
      released = true;
      lock.close();
      await removeLease(marker);
    },
  };
}

export async function acquireDatabaseRestoreLease(
  databasePath: string,
): Promise<DatabaseRuntimeLease> {
  const directory = runtimeDirectory(databasePath);
  await mkdir(directory, { recursive: true });
  const restoreLock = path.join(directory, 'restore.lock');
  let acquired = false;
  for (let attempt = 0; attempt < 2 && !acquired; attempt += 1) {
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    let createdLock = false;
    try {
      handle = await open(restoreLock, 'wx');
      createdLock = true;
      await handle.writeFile(
        JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() }),
        'utf8',
      );
      acquired = true;
    } catch (error) {
      if (
        !(error instanceof Error && 'code' in error && error.code === 'EEXIST') ||
        (await liveRestoreLock(restoreLock))
      ) {
        throw new Error('Another database restore is already in progress', { cause: error });
      }
    } finally {
      await handle?.close().catch(() => undefined);
      if (createdLock && !acquired) await rm(restoreLock, { force: true }).catch(() => undefined);
    }
  }
  if (!acquired) throw new Error('Could not acquire the database restore lock');
  try {
    const active = await activeServerPids(directory, true);
    if (active.length > 0) {
      throw new Error(
        `Cannot restore while Simple Memory is running (active process IDs: ${active.join(', ')}). Stop every MCP process and retry.`,
      );
    }
  } catch (error) {
    await rm(restoreLock, { force: true });
    throw error;
  }
  let released = false;
  return {
    release: async () => {
      if (released) return;
      released = true;
      await rm(restoreLock, { force: true });
    },
  };
}

import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { open, rename, rm, writeFile } from 'node:fs/promises';
import { connect, type Socket } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import type { AppConfig } from '../config.js';
import { Logger } from '../logger.js';
import { withProcessLock } from '../operations/process-lock.js';
import {
  address,
  authenticate,
  HostDisconnectedError,
  type LocalEndpoint,
  localEndpoint,
  readTicket,
} from './local-endpoint.js';
import { relaySession } from './stdio-session.js';

async function launch(endpoint: LocalEndpoint, signal: AbortSignal): Promise<Buffer> {
  const key = randomBytes(32);
  // A killed launcher must never leave a partially written ticket.
  const pending = `${endpoint.ticket}.pending`;
  await writeFile(pending, key, { mode: 0o600 });
  await rename(pending, endpoint.ticket);
  const script = fileURLToPath(
    new URL(
      import.meta.url.endsWith('.ts') ? './stdio-host.ts' : './stdio-host.js',
      import.meta.url,
    ),
  );
  // Keep the previous launch's diagnostics available through a restart.
  try {
    await rename(endpoint.log, `${endpoint.log}.previous`);
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
  }
  const log = await open(endpoint.log, 'wx', 0o600);
  try {
    signal.throwIfAborted();
    const child = spawn(process.execPath, [...process.execArgv, script, address(endpoint, key)], {
      detached: true,
      windowsHide: true,
      stdio: ['ignore', 'ignore', log.fd, 'ipc'],
    });
    try {
      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(
          () => reject(new Error('Timed out launching shared stdio host')),
          120000,
        );
        function finish(error?: Error) {
          clearTimeout(timeout);
          signal.removeEventListener('abort', cancel);
          if (error) reject(error);
          else resolve();
        }
        function cancel() {
          finish(signal.reason);
        }
        signal.addEventListener('abort', cancel, { once: true });
        child.once('error', finish);
        child.once('exit', () =>
          finish(new Error(`Local host failed to start. See ${endpoint.log}`)),
        );
        child.once('message', (message) =>
          finish(message === 'listening' ? undefined : new Error(String(message))),
        );
      });
    } catch (error) {
      child.kill();
      throw error;
    } finally {
      if (child.connected) child.disconnect();
      child.unref();
    }
    return key;
  } finally {
    await log.close();
  }
}

async function attach(
  endpoint: LocalEndpoint,
  key: Buffer,
  signal: AbortSignal,
): Promise<Socket | null> {
  signal.throwIfAborted();
  const socket = connect(address(endpoint, key));
  try {
    await once(socket, 'connect', {
      signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]),
    });
  } catch (error) {
    socket.destroy();
    if (
      error instanceof Error &&
      'code' in error &&
      (error.code === 'ENOENT' || error.code === 'ECONNREFUSED')
    )
      return null;
    throw error;
  }
  const cancel = () => socket.destroy();
  signal.addEventListener('abort', cancel, { once: true });
  try {
    signal.throwIfAborted();
    await authenticate(socket, key, 'bridge');
    return socket;
  } catch (error) {
    socket.destroy();
    throw error;
  } finally {
    signal.removeEventListener('abort', cancel);
  }
}

async function join(endpoint: LocalEndpoint, signal: AbortSignal): Promise<Socket> {
  let previous: Buffer | undefined;
  try {
    previous = await readTicket(endpoint);
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
  }
  if (previous) {
    const connected = await attach(endpoint, previous, signal);
    if (connected) return connected;
    if (process.platform !== 'win32') await rm(address(endpoint, previous), { force: true });
    await rm(endpoint.ticket, { force: true });
  }
  signal.throwIfAborted();
  const key = await launch(endpoint, signal).catch(async (error) => {
    await rm(endpoint.ticket, { force: true });
    throw error;
  });
  const socket = await attach(endpoint, key, signal);
  if (!socket) throw new Error('Shared stdio host exited before accepting a connection');
  return socket;
}

export async function bridgeStdio(config: AppConfig): Promise<void> {
  const endpoint = await localEndpoint(config);
  const logger = new Logger(config.logLevel);
  await relaySession(async (signal) => {
    // A dying host may briefly accept connections before its listener closes.
    // Repeat discovery on EOF only. Never retry a failed authentication proof.
    for (let attempt = 0; ; attempt++) {
      try {
        const socket = await withProcessLock(
          endpoint.lock,
          () => join(endpoint, signal),
          AbortSignal.any([signal, AbortSignal.timeout(150000)]),
        );
        logger.info('Connected to shared Simple Memory host', { log: endpoint.log });
        return socket;
      } catch (error) {
        if (!(error instanceof HostDisconnectedError) || attempt >= 2) throw error;
        await delay(100 * (attempt + 1), undefined, { signal });
      }
    }
  });
}

import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { open, rename, rm, writeFile } from 'node:fs/promises';
import { connect, type Socket } from 'node:net';
import { fileURLToPath } from 'node:url';
import type { AppConfig } from '../config.js';
import { Logger } from '../logger.js';
import { withProcessLock } from '../operations/process-lock.js';
import {
  address,
  authenticate,
  type LocalEndpoint,
  localEndpoint,
  readTicket,
} from './local-endpoint.js';

async function launch(endpoint: LocalEndpoint): Promise<Buffer> {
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
          if (error) reject(error);
          else resolve();
        }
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

async function attach(endpoint: LocalEndpoint, key: Buffer): Promise<Socket | null> {
  const socket = connect(address(endpoint, key));
  try {
    await once(socket, 'connect', { signal: AbortSignal.timeout(10000) });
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
  try {
    await authenticate(socket, key, 'bridge');
    return socket;
  } catch (error) {
    socket.destroy();
    throw error;
  }
}

async function join(endpoint: LocalEndpoint): Promise<Socket> {
  let previous: Buffer | undefined;
  try {
    previous = await readTicket(endpoint);
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
  }
  if (previous) {
    const connected = await attach(endpoint, previous);
    if (connected) return connected;
    if (process.platform !== 'win32') await rm(address(endpoint, previous), { force: true });
    await rm(endpoint.ticket, { force: true });
  }
  const key = await launch(endpoint).catch(async (error) => {
    await rm(endpoint.ticket, { force: true });
    throw error;
  });
  const socket = await attach(endpoint, key);
  if (!socket) throw new Error('Shared stdio host exited before accepting a connection');
  return socket;
}

export async function bridgeStdio(config: AppConfig): Promise<void> {
  const endpoint = await localEndpoint(config);
  const socket = await withProcessLock(
    endpoint.lock,
    () => join(endpoint),
    AbortSignal.timeout(150000),
  );
  new Logger(config.logLevel).info('Connected to shared Simple Memory host', { log: endpoint.log });
  socket.on('error', (error) => {
    process.stderr.write(`${String(error)}\n`);
    process.exitCode = 1;
  });
  socket.once('close', () => {
    process.stdin.unpipe(socket);
    process.stdin.pause();
    if (!process.stdin.readableEnded) process.exitCode = 1;
  });
  process.stdout.once('error', () => socket.destroy());
  process.stdin.once('error', () => socket.destroy());
  process.stdin.pipe(socket).pipe(process.stdout);
}

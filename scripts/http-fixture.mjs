#!/usr/bin/env node
import { spawn } from 'node:child_process';

import net from 'node:net';

import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
async function availablePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : undefined;
  await new Promise((resolve) => server.close(resolve));
  if (!port) throw new Error('Could not reserve an HTTP probe port');
  return port;
}

function launch(dataDir, overrides) {
  const environment = Object.fromEntries(
    Object.entries(process.env).filter(
      ([name]) => !name.toUpperCase().startsWith('SIMPLE_MEMORY_'),
    ),
  );
  return spawn(process.execPath, [path.join(root, 'dist', 'index.js')], {
    cwd: root,
    env: {
      ...environment,
      SIMPLE_MEMORY_DATA_DIR: dataDir,
      SIMPLE_MEMORY_LOG_LEVEL: 'info',
      SIMPLE_MEMORY_MODELS: 'disabled',
      SIMPLE_MEMORY_TRANSPORT: 'http',
      ...overrides,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
}

async function waitForListening(child) {
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('HTTP server startup timed out')), 15_000);
    let stderr = '';
    const finish = (callback) => {
      clearTimeout(timer);
      callback();
    };
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString('utf8');
      if (stderr.includes('listening with stateless Streamable HTTP')) finish(resolve);
    });
    child.once('exit', (code) =>
      finish(() => reject(new Error(`HTTP server exited with ${String(code)}: ${stderr}`))),
    );
    child.once('error', (error) => finish(() => reject(error)));
  });
}

async function stop(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  child.kill();
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, 5_000);
    child.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

export { availablePort, launch, stop, waitForListening };

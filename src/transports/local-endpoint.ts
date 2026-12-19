import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { access, constants, lstat, mkdir, readFile, stat } from 'node:fs/promises';
import type { Socket } from 'node:net';
import { userInfo } from 'node:os';
import path from 'node:path';
import type { AppConfig } from '../config.js';
import { SIMPLE_MEMORY_VERSION } from '../version.js';

export interface LocalEndpoint {
  lock: string;
  ticket: string;
  log: string;
}

// MCP launchers add unrelated project directories to PATH. Compare the tools
// used by managed provisioning without running them or hashing the entire PATH.
async function executablePath(command: string): Promise<string | null> {
  const windows = process.platform === 'win32';
  const file = windows && !/\.exe$/i.test(command) ? `${command}.exe` : command;
  if (path.basename(file) !== file) return path.resolve(file);
  const directories = (process.env.PATH ?? (windows ? '' : '/usr/bin:/bin')).split(path.delimiter);
  if (windows) directories.unshift(process.cwd());
  for (const directory of directories) {
    const candidate = path.resolve(directory, file);
    try {
      await access(candidate, constants.X_OK);
      if ((await stat(candidate)).isFile()) return candidate;
    } catch {
      // Missing or inaccessible PATH entry.
    }
  }
  return null;
}

async function provisioningTools(config: AppConfig) {
  const env = process.env;
  if (!config.modelsEnabled || env.SIMPLE_MEMORY_PYTHON || env.SIMPLE_MEMORY_PYTHON_PROJECT)
    return null;
  return Promise.all([
    process.platform !== 'darwin' && !env.SIMPLE_MEMORY_TORCH_BACKEND?.trim()
      ? executablePath('nvidia-smi')
      : null,
    env.SIMPLE_MEMORY_UV ? executablePath(env.SIMPLE_MEMORY_UV) : null,
  ]);
}

export async function localEndpoint(config: AppConfig): Promise<LocalEndpoint> {
  const user = userInfo();
  // Keep the capability outside potentially shared database directories. Short
  // paths also fit the smallest supported Unix socket path limit (macOS).
  const directory =
    process.platform === 'win32'
      ? path.join(user.homedir, 'AppData', 'Local', 'simple-memory', 'ipc')
      : path.join('/tmp', `simple-memory-${String(user.uid)}`);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const stat = await lstat(directory);
  if (
    !stat.isDirectory() ||
    (process.platform !== 'win32' && (stat.uid !== user.uid || (stat.mode & 0o077) !== 0))
  ) {
    throw new Error('Unsafe Simple Memory IPC directory');
  }
  // Match effective configuration, including fixed grants and Python overrides.
  // Never publish the environment or the access configuration in discovery files.
  const environment = Object.keys(process.env)
    .map((name) => (process.platform === 'win32' ? name.toUpperCase() : name))
    .filter((name) =>
      /^(?:LD_|DYLD_|SYSTEMROOT$|HOME$|XDG_CACHE_HOME$|HF_|HUGGINGFACE_|TRANSFORMERS_|SENTENCE_TRANSFORMERS_|TORCH|PYTORCH|CUDA|NVIDIA_|HIP_|ROCR_|HSA_|MPS_|XPU_|ZE_|ONEAPI_|SYCL_|OMP_|MKL_|OPENBLAS_|NUMEXPR_|TOKENIZERS_|PYTHON|SIMPLE_MEMORY_(?:PYTHON|UV|TORCH))/.test(
        name,
      ),
    )
    .sort()
    .map((name) => [name, process.env[name]]);
  const id = createHash('sha256')
    .update(
      JSON.stringify([
        SIMPLE_MEMORY_VERSION,
        process.platform,
        process.arch,
        process.versions.node,
        config,
        environment,
        await provisioningTools(config),
      ]),
    )
    .digest('hex');
  const root = path.join(directory, id);
  return { lock: `${root}.sqlite`, ticket: `${root}.key`, log: `${root}.log` };
}

export async function readTicket(endpoint: LocalEndpoint): Promise<Buffer> {
  const key = await readFile(endpoint.ticket);
  if (key.length !== 32) throw new Error('Invalid local host ticket');
  return key;
}

export function address(endpoint: LocalEndpoint, key: Buffer): string {
  const name = createHash('sha256').update(key).digest('hex').slice(0, 40);
  return process.platform === 'win32'
    ? `\\\\.\\pipe\\simple-memory-${name}`
    : path.join(path.dirname(endpoint.ticket), `${name}.sock`);
}

export class HostDisconnectedError extends Error {}

// Consume exactly the handshake bytes. Leave the stream paused for the MCP SDK.
function read(socket: Socket, length: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    function clear() {
      socket.off('readable', receive);
      socket.off('close', closed);
      socket.off('end', closed);
      socket.off('error', closed);
    }
    function closed() {
      clear();
      reject(new HostDisconnectedError('Local host closed during authentication'));
    }
    function receive() {
      const bytes: unknown = socket.read(length);
      if (Buffer.isBuffer(bytes) && bytes.length === length) {
        clear();
        resolve(bytes);
      } else if (socket.destroyed || socket.readableEnded || bytes !== null) closed();
    }
    socket.on('readable', receive);
    socket.once('close', closed);
    socket.once('end', closed);
    socket.once('error', closed);
    receive();
  });
}

export async function authenticate(
  socket: Socket,
  key: Buffer,
  role: 'host' | 'bridge',
): Promise<void> {
  const timer = setTimeout(() => socket.destroy(), 10000);
  try {
    const nonce = randomBytes(32);
    socket.write(nonce);
    const peer = await read(socket, 32);
    const host = role === 'host';
    const proof = (side: string) =>
      createHmac('sha256', key)
        .update(side)
        .update(host ? nonce : peer)
        .update(host ? peer : nonce)
        .digest();
    if (!host) socket.write(proof(role));
    if (!timingSafeEqual(await read(socket, 32), proof(host ? 'bridge' : 'host'))) {
      throw new Error('Local host authentication failed');
    }
    if (host) socket.write(proof(role));
  } finally {
    clearTimeout(timer);
  }
}

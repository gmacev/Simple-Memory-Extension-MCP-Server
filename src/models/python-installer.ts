import { execFile } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { access, mkdir, readdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';
import * as z from 'zod/v4';
import type { Logger } from '../logger.js';
import { workerEnvironment } from './worker-environment.js';

const exec = promisify(execFile);
const wheelManifest = z.object({
  version: z.string().regex(/^[0-9]+\.[0-9]+\.[0-9]+$/u),
  wheels: z.record(
    z.string(),
    z.object({
      url: z.string().url(),
      sha256: z.string().regex(/^[a-f0-9]{64}$/u),
      size: z
        .number()
        .int()
        .positive()
        .max(80 * 1024 * 1024),
    }),
  ),
});
type UvWheel = z.infer<typeof wheelManifest>['wheels'][string];

async function downloadWheel(wheel: UvWheel, signal?: AbortSignal): Promise<Uint8Array> {
  const { EnvHttpProxyAgent, fetch } = await import('undici');
  const timeout = AbortSignal.timeout(120_000);
  const dispatcher = new EnvHttpProxyAgent();
  try {
    const response = await fetch(wheel.url, {
      dispatcher,
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    });
    if (!response.ok || !response.body) {
      throw new Error(`Could not download uv (HTTP ${response.status})`);
    }
    const payload = new Uint8Array(wheel.size);
    const reader = response.body.getReader();
    let written = 0;
    for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
      if (chunk.value.length > payload.length - written) {
        throw new Error('The downloaded uv wheel exceeds its declared size');
      }
      payload.set(chunk.value, written);
      written += chunk.value.length;
    }
    if (
      written !== wheel.size ||
      createHash('sha256').update(payload).digest('hex') !== wheel.sha256
    ) {
      throw new Error('The downloaded uv wheel failed its integrity check');
    }
    return payload;
  } finally {
    await dispatcher.destroy();
  }
}

async function exists(file: string): Promise<boolean> {
  try {
    await access(file);
    return true;
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return false;
    throw error;
  }
}

async function installUv(
  root: string,
  project: string,
  logger: Logger,
  signal?: AbortSignal,
): Promise<string> {
  if (process.env.SIMPLE_MEMORY_UV) return process.env.SIMPLE_MEMORY_UV;
  const manifest = wheelManifest.parse(
    JSON.parse(await readFile(path.join(project, 'uv-wheels.json'), 'utf8')),
  );
  const platform = `${process.platform}-${process.arch}`;
  const wheel = manifest.wheels[platform];
  if (!wheel) throw new Error(`No uv wheel is available for ${platform}`);
  const filename = process.platform === 'win32' ? 'uv.exe' : 'uv';
  const directory = path.join(root, 'tools', manifest.version);
  const executable = path.join(directory, filename);
  if (await exists(executable)) return executable;

  logger.info(`Downloading uv ${manifest.version}`);
  const { unzipSync } = await import('fflate');
  const payload = await downloadWheel(wheel, signal);
  const binaries = Object.values(
    unzipSync(payload, {
      filter: ({ name }) => name.endsWith(`.data/scripts/${filename}`),
    }),
  );
  const [binary] = binaries;
  if (binaries.length !== 1 || !binary)
    throw new Error('The uv wheel does not contain its executable');

  await mkdir(directory, { recursive: true });
  const temporary = path.join(directory, randomUUID());
  try {
    await writeFile(temporary, binary, { flag: 'wx', mode: 0o700 });
    if (!(await exists(executable))) {
      try {
        await rename(temporary, executable);
      } catch (error) {
        if (!(await exists(executable))) throw error;
      }
    }
  } finally {
    await rm(temporary, { force: true });
  }
  return executable;
}

async function findWindowsPython(
  directory: string,
  version: string,
  options: {
    env: NodeJS.ProcessEnv;
    signal: AbortSignal | undefined;
    windowsHide: boolean;
  },
): Promise<string | undefined> {
  const arch = process.arch === 'x64' ? 'x86_64' : 'aarch64';
  const prefix = `cpython-${version}.`;
  const suffix = `-windows-${arch}-none`;
  const entries = (await exists(directory))
    ? await readdir(directory, { withFileTypes: true })
    : [];
  const candidates = entries.flatMap((entry) => {
    if (!entry.isDirectory() || !entry.name.startsWith(prefix) || !entry.name.endsWith(suffix))
      return [];
    const patch = entry.name.slice(prefix.length, -suffix.length);
    return /^\d+$/u.test(patch) ? [{ directory: entry.name, patch: Number(patch) }] : [];
  });
  for (const candidate of candidates.sort((a, b) => b.patch - a.patch)) {
    const python = path.join(directory, candidate.directory, 'python.exe');
    try {
      const { stdout } = await exec(
        python,
        ['-I', '-c', 'import sys, venv; print(sys.implementation.name, sys.version.split()[0])'],
        { ...options, timeout: 15_000 },
      );
      if (stdout.trim() === `cpython ${version}.${candidate.patch}`) return python;
    } catch {
      options.signal?.throwIfAborted();
    }
  }
  return undefined;
}

export async function preparePrivatePython(
  root: string,
  project: string,
  logger: Logger,
  signal?: AbortSignal,
): Promise<{ python: string; uv: string; env: NodeJS.ProcessEnv }> {
  const version = (await readFile(path.join(project, '.python-version'), 'utf8')).trim();
  const uv = await installUv(root, project, logger, signal);
  const env = {
    ...workerEnvironment(),
    UV_PYTHON_INSTALL_DIR: path.join(root, 'tools', 'python'),
    UV_PYTHON_DOWNLOADS: 'automatic',
  };
  const options = { env, signal, windowsHide: true, timeout: 300_000 };
  const request = `cpython@${version}`;
  const install = ['python', 'install', '--no-config', '--no-bin'];
  if (process.platform === 'win32') {
    // uv's minor-version junction can be inaccessible under MSIX AppData virtualization.
    // Bootstrap and uv sync both accept the patch-level executable directly.
    const directory = env.UV_PYTHON_INSTALL_DIR;
    const existing = await findWindowsPython(directory, version, options);
    if (existing) return { python: existing, uv, env };

    logger.info(`Downloading a private Python ${version} runtime`);
    try {
      await exec(uv, [...install, '--no-registry', request], options);
    } catch (error) {
      signal?.throwIfAborted();
      if (
        !(error instanceof Error) ||
        !('stderr' in error) ||
        !/Missing expected target directory for Python minor version link|Failed to create Python minor version link directory/u.test(
          String(error.stderr),
        )
      ) {
        throw error;
      }
      const python = await findWindowsPython(directory, version, options);
      if (!python) throw error;
      logger.info('Using private Python directly after uv could not create its minor-version link');
      return { python, uv, env };
    }
    const python = await findWindowsPython(directory, version, options);
    if (!python) throw new Error(`uv did not install a usable private CPython ${version} runtime`);
    return { python, uv, env };
  }
  const find = [
    'python',
    'find',
    '--no-config',
    '--managed-python',
    '--no-python-downloads',
    request,
  ];
  let python: string;
  try {
    python = (await exec(uv, find, options)).stdout.trim();
  } catch {
    signal?.throwIfAborted();
    logger.info(`Downloading a private Python ${version} runtime`);
    await exec(uv, [...install, request], options);
    python = (await exec(uv, find, options)).stdout.trim();
  }
  if (!path.isAbsolute(python))
    throw new Error('uv did not return an absolute Python executable path');
  return { python, uv, env };
}

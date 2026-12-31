import { spawn } from 'node:child_process';
import { cp, mkdir, mkdtemp, rm } from 'node:fs/promises';
import path from 'node:path';
import * as z from 'zod/v4';
import manifest from '../../package.json' with { type: 'json' };
import type { AppConfig } from '../config.js';
import type { Logger } from '../logger.js';
import { withProcessLock } from '../operations/process-lock.js';
import { preparePrivatePython } from './python-installer.js';

const workerPaths = z.object({
  pythonExecutablePath: z.string(),
  pythonLaunchPath: z.string().min(1).optional(),
  pythonProjectPath: z.string(),
  warmupIdentity: z.string().min(1).optional(),
});
export type WorkerPaths = z.infer<typeof workerPaths>;

export async function provisionWorker(
  config: AppConfig,
  logger: Logger,
  signal?: AbortSignal,
): Promise<WorkerPaths> {
  const root = path.join(config.dataDir, 'model-runtime');
  const project = config.pythonProjectPath;
  await mkdir(root, { recursive: true });
  const snapshot = await mkdtemp(path.join(root, `snapshot-${process.pid}-`));
  try {
    // Preserve the files shipped by this release before another npx launch replaces them.
    for (const entry of manifest.files) {
      if (!entry.startsWith('python/')) continue;
      const file = entry.slice('python/'.length);
      await cp(path.join(project, file), path.join(snapshot, file), {
        recursive: true,
        filter: (source) => !['__pycache__', '.pytest_cache'].includes(path.basename(source)),
      });
    }
    const { python, uv, env } = await withProcessLock(
      path.join(root, 'tools.sqlite'),
      () => preparePrivatePython(root, snapshot, logger, signal),
      signal,
    );
    signal?.throwIfAborted();
    return await bootstrap(python, snapshot, root, { ...env, SIMPLE_MEMORY_UV: uv }, signal);
  } finally {
    await rm(snapshot, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  }
}

async function bootstrap(
  executable: string,
  project: string,
  root: string,
  env: NodeJS.ProcessEnv,
  signal?: AbortSignal,
): Promise<WorkerPaths> {
  const result = await new Promise<string>((resolve, reject) => {
    const child = spawn(
      executable,
      [
        '-I',
        '-u',
        path.join(project, 'bootstrap_runtime.py'),
        root,
        String(process.pid),
        '--watch-parent',
      ],
      {
        stdio: ['pipe', 'pipe', 'pipe'],
        windowsHide: true,
        env,
      },
    );
    const cancel = () => child.stdin.end();
    child.stdin.on('error', () => undefined);
    signal?.addEventListener('abort', cancel, { once: true });
    let output = '';
    let errorTail = '';
    child.stdout.setEncoding('utf8').on('data', (text: string) => {
      output += text;
    });
    child.stderr.setEncoding('utf8').on('data', (text: string) => {
      errorTail = (errorTail + text).slice(-2_000);
      process.stderr.write(text);
    });
    child.once('error', reject);
    child.once('close', (code) => {
      signal?.removeEventListener('abort', cancel);
      if (signal?.aborted) reject(signal.reason);
      else if (code === 0) resolve(output);
      else reject(new Error(`Python runtime setup failed: ${errorTail.trim()}`));
    });
  });
  return workerPaths.parse(JSON.parse(result));
}

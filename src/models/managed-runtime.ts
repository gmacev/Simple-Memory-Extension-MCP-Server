import { execFile, spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
  access,
  copyFile,
  cp,
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import type { Logger } from '../logger.js';

const exec = promisify(execFile);
const workerPaths = z.object({
  pythonExecutablePath: z.string(),
  pythonProjectPath: z.string(),
});
type WorkerPaths = z.infer<typeof workerPaths>;

async function findPython(project: string, signal?: AbortSignal): Promise<string> {
  const version = (await readFile(path.join(project, '.python-version'), 'utf8')).trim();
  const candidates: [string, string[]][] =
    process.platform === 'win32'
      ? [
          ['py', [`-${version}`]],
          ['python', []],
          [`python${version}`, []],
        ]
      : [
          [`python${version}`, []],
          ['python3', []],
          ['python', []],
        ];
  for (const [command, arguments_] of candidates) {
    try {
      const { stdout } = await exec(
        command,
        [
          ...arguments_,
          '-I',
          '-X',
          'utf8',
          '-c',
          'import json, sys; print(json.dumps([sys.version.split()[0], sys.executable]))',
        ],
        { signal, timeout: 5_000, windowsHide: true },
      );
      const [installed, executable] = z.tuple([z.string(), z.string()]).parse(JSON.parse(stdout));
      if (installed.startsWith(`${version}.`) && path.isAbsolute(executable)) return executable;
    } catch {
      signal?.throwIfAborted();
    }
  }
  throw new Error(`Install Python ${version} and make it available on PATH to use local models`);
}

export class ManagedModelRuntime {
  private paths: WorkerPaths | undefined;
  private pending: Promise<void> | undefined;
  private failure: string | undefined;
  private warmed = false;

  public constructor(
    private readonly config: AppConfig,
    private readonly logger: Logger,
  ) {}

  public get status(): 'preparing' | 'ready' | 'failed' {
    return this.failure ? 'failed' : this.warmed ? 'ready' : 'preparing';
  }

  public get worker(): WorkerPaths {
    if (!this.paths) {
      throw new Error(this.failure ?? 'Simple Memory is preparing the local model runtime');
    }
    return this.paths;
  }

  public requireReady(): void {
    if (this.status === 'ready') return;
    throw new Error(
      this.failure
        ? 'Local model preparation failed; see the server logs for details'
        : 'Simple Memory is preparing the local models',
    );
  }

  public prepare(signal?: AbortSignal): Promise<void> {
    if (this.paths) return Promise.resolve();
    this.pending ??= this.provision(signal).catch((error: unknown) => {
      this.failure = error instanceof Error ? error.message : String(error);
      this.pending = undefined;
      throw error;
    });
    return this.pending;
  }

  private async provision(signal?: AbortSignal): Promise<void> {
    const root = path.join(this.config.dataDir, 'model-runtime');
    const project = this.config.pythonProjectPath;
    await mkdir(root, { recursive: true });
    const snapshot = await mkdtemp(path.join(tmpdir(), 'simple-memory-python-'));
    try {
      await Promise.all([
        ...[
          '.python-version',
          'bootstrap_runtime.py',
          'optimize_imports.py',
          'pyproject.toml',
          'uv.lock',
          'uv-wheels.json',
        ].map((file) => copyFile(path.join(project, file), path.join(snapshot, file))),
        cp(path.join(project, 'src'), path.join(snapshot, 'src'), {
          recursive: true,
          filter: (source) => !['__pycache__', '.pytest_cache'].includes(path.basename(source)),
        }),
      ]);
      const executable = await findPython(snapshot, signal);
      signal?.throwIfAborted();
      this.paths = await this.bootstrap(executable, snapshot, root, signal);
      this.failure = undefined;
    } finally {
      await rm(snapshot, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    }
  }

  private async bootstrap(
    executable: string,
    project: string,
    root: string,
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
          env: process.env,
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

  public async warmOnChange(
    warm: (progress: (message: string) => void) => Promise<unknown>,
  ): Promise<void> {
    const { pythonExecutablePath, pythonProjectPath } = this.worker;
    const key = createHash('sha256')
      .update(
        JSON.stringify([
          pythonExecutablePath,
          pythonProjectPath,
          this.config.device,
          this.config.embeddingModel,
          this.config.embeddingRevision,
          this.config.embeddingDimension,
          this.config.queryInstruction,
          process.env.HF_HOME,
          process.env.HF_HUB_CACHE,
          process.env.HUGGINGFACE_HUB_CACHE,
          process.env.XDG_CACHE_HOME,
        ]),
      )
      .digest('hex');
    const directory = path.join(this.config.dataDir, 'model-runtime', 'models-ready');
    const marker = path.join(directory, key);
    try {
      await access(marker);
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      try {
        await warm((message) => this.logger.info(message));
      } catch (cause) {
        this.failure = cause instanceof Error ? cause.message : String(cause);
        throw cause;
      }
      await mkdir(directory, { recursive: true });
      const temporary = `${marker}-${randomUUID()}.tmp`;
      try {
        await writeFile(temporary, '', { flag: 'wx' });
        await rename(temporary, marker);
      } finally {
        await rm(temporary, { force: true });
      }
    }
  }

  public markReady(): void {
    this.warmed = true;
    this.failure = undefined;
  }

  public markFailed(error: unknown): void {
    this.failure = error instanceof Error ? error.message : String(error);
  }
}

export function managedModelRuntime(config: AppConfig, logger: Logger): ManagedModelRuntime | null {
  if (
    !config.modelsEnabled ||
    process.env.SIMPLE_MEMORY_PYTHON ||
    process.env.SIMPLE_MEMORY_PYTHON_PROJECT
  ) {
    return null;
  }
  return new ManagedModelRuntime(config, logger);
}

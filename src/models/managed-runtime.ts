import { createHash } from 'node:crypto';
import { access, mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import timers from 'node:timers/promises';
import type { MemoryService } from '../application/memory-service.js';
import { type AppConfig, DEFAULT_RERANKER_MODEL, DEFAULT_RERANKER_REVISION } from '../config.js';
import type { Logger } from '../logger.js';
import { withEmbeddingUpgrade } from '../operations/database-runtime.js';
import { SIMPLE_MEMORY_VERSION } from '../version.js';
import { provisionWorker, type WorkerPaths } from './worker-bootstrap.js';

export interface ModelReadiness {
  readonly status: 'preparing' | 'ready' | 'failed';
  readonly message: string | undefined;
  requireReady(): void;
}

// Only these public stages reach clients. Logs may contain private paths or database counts.
type Stage =
  | 'preparing the local Python runtime'
  | 'checking model readiness'
  | 'loading the embedding model'
  | 'loading the reranker'
  | 'verifying model runtime health'
  | 'recording model readiness'
  | 'checking the semantic index'
  | 'validating the embedding model for the semantic index'
  | 'updating the semantic index'
  | 'running background model tasks';
export type ModelProgress = (message: string, stage?: Stage) => void;
const maxAttempts = 3;

type StartupService = Pick<MemoryService, 'warmModels' | 'upgradeEmbeddingIndex' | 'runModelTasks'>;

export class ManagedModelRuntime implements ModelReadiness {
  private paths: WorkerPaths | undefined;
  private preparing: Promise<WorkerPaths> | undefined;
  private state: ModelReadiness['status'] = 'preparing';
  private stage: Stage = 'preparing the local Python runtime';
  private retryAt: number | undefined;

  public constructor(
    private readonly config: AppConfig,
    private readonly logger: Logger,
    private readonly provision = provisionWorker,
  ) {}

  public get status(): ModelReadiness['status'] {
    return this.state;
  }

  public get message(): string | undefined {
    if (this.state === 'ready') return undefined;
    if (this.state === 'failed') {
      if (this.stage === 'running background model tasks') {
        return 'Background model tasks failed. See the server logs for details.';
      }
      return `Model preparation failed after ${maxAttempts} attempts. Last step: ${this.stage}. See the server logs for details.`;
    }
    if (this.retryAt !== undefined) {
      const seconds = Math.max(0, Math.ceil((this.retryAt - Date.now()) / 1000));
      return `Model preparation failed while ${this.stage}. Retrying in ${seconds} seconds.`;
    }
    return `Simple Memory is ${this.stage}.`;
  }

  private readonly reportProgress: ModelProgress = (message, stage) => {
    if (stage) this.stage = stage;
    this.logger.info(message);
  };

  public get worker(): WorkerPaths {
    if (!this.paths) {
      throw new Error('Simple Memory is preparing the local model runtime');
    }
    return this.paths;
  }

  public requireReady(): void {
    const message = this.message;
    if (message) throw new Error(message);
  }

  public async prepare(signal?: AbortSignal): Promise<void> {
    if (this.paths) return;
    this.preparing ??= this.provision(this.config, this.logger, signal).finally(() => {
      this.preparing = undefined;
    });
    this.paths = await this.preparing;
  }

  private async warmOnChange(service: StartupService, signal: AbortSignal): Promise<void> {
    const { pythonExecutablePath, pythonProjectPath, warmupIdentity } = this.worker;
    // Keep the legacy key for default settings. Transformers 4 (Intel macOS)
    // and Sentence Transformers can use caches separate from the Hub.
    const cacheOverrides = [
      process.env.TRANSFORMERS_CACHE,
      process.env.SENTENCE_TRANSFORMERS_HOME,
      process.env.HF_HUB_OFFLINE,
      process.env.TRANSFORMERS_OFFLINE,
      this.config.localFilesOnly,
    ];
    const key = createHash('sha256')
      .update(
        JSON.stringify([
          pythonExecutablePath,
          warmupIdentity ?? pythonProjectPath,
          this.config.device,
          this.config.embeddingModel,
          this.config.embeddingRevision,
          this.config.embeddingDimension,
          this.config.queryInstruction,
          DEFAULT_RERANKER_MODEL,
          DEFAULT_RERANKER_REVISION,
          process.env.HF_HOME,
          process.env.HF_HUB_CACHE,
          process.env.HUGGINGFACE_HUB_CACHE,
          process.env.XDG_CACHE_HOME,
          ...(cacheOverrides.some(Boolean) ? cacheOverrides : []),
        ]),
      )
      .digest('hex');
    const directory = path.join(this.config.dataDir, 'model-runtime', 'models-ready');
    const marker = path.join(directory, key);
    try {
      await access(marker);
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      await service.warmModels(this.reportProgress);
      signal.throwIfAborted();
      this.stage = 'recording model readiness';
      await mkdir(directory, { recursive: true });
      // The marker is empty. Creating it after a successful warm-up is atomic.
      await writeFile(marker, '');
    }
  }

  public async run(service: StartupService, signal: AbortSignal): Promise<void> {
    try {
      await this.initialize(service, signal);
      this.state = 'ready';
      this.stage = 'running background model tasks';
      await service.runModelTasks(signal);
    } catch (error) {
      if (signal.aborted) return;
      this.state = 'failed';
      this.logger.warn('Local model preparation failed', { error: String(error) });
    }
  }

  private async initialize(service: StartupService, signal: AbortSignal): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        signal.throwIfAborted();
        this.retryAt = undefined;
        this.stage = 'preparing the local Python runtime';
        await this.prepare(signal);
        signal.throwIfAborted();
        this.stage = 'checking model readiness';
        await this.warmOnChange(service, signal);
        this.stage = 'checking the semantic index';
        await withEmbeddingUpgrade(
          this.config.databasePath,
          SIMPLE_MEMORY_VERSION,
          async () => {
            signal.throwIfAborted();
            await service.upgradeEmbeddingIndex(this.reportProgress, signal);
          },
          signal,
        );
        signal.throwIfAborted();
        return;
      } catch (error) {
        if (signal.aborted || attempt >= maxAttempts) throw error;
        const delay = 30_000 * attempt;
        this.retryAt = Date.now() + delay;
        this.logger.warn('Local model preparation will retry', { error: String(error), attempt });
        await timers.setTimeout(delay, undefined, { signal });
      }
    }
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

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
  requireReady(): void;
}

type StartupService = Pick<
  MemoryService,
  'warmModels' | 'upgradeEmbeddingIndex' | 'hasPendingIndexWork' | 'reindexPending'
>;

export class ManagedModelRuntime implements ModelReadiness {
  private paths: WorkerPaths | undefined;
  private preparing: Promise<WorkerPaths> | undefined;
  private state: ModelReadiness['status'] = 'preparing';

  public constructor(
    private readonly config: AppConfig,
    private readonly logger: Logger,
    private readonly provision = provisionWorker,
  ) {}

  public get status(): ModelReadiness['status'] {
    return this.state;
  }

  public get worker(): WorkerPaths {
    if (!this.paths) {
      throw new Error('Simple Memory is preparing the local model runtime');
    }
    return this.paths;
  }

  public requireReady(): void {
    if (this.status === 'ready') return;
    throw new Error(
      this.state === 'failed'
        ? 'Local model preparation failed; see the server logs for details'
        : 'Simple Memory is preparing the local models',
    );
  }

  public async prepare(signal?: AbortSignal): Promise<void> {
    if (this.paths) return;
    this.preparing ??= this.provision(this.config, this.logger, signal).finally(() => {
      this.preparing = undefined;
    });
    this.paths = await this.preparing;
  }

  private async warmOnChange(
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
          DEFAULT_RERANKER_MODEL,
          DEFAULT_RERANKER_REVISION,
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
      await warm((message) => this.logger.info(message));
      await mkdir(directory, { recursive: true });
      // The marker is empty. Creating it after a successful warm-up is atomic.
      await writeFile(marker, '');
    }
  }

  public async run(service: StartupService, signal: AbortSignal): Promise<void> {
    try {
      await this.initialize(service, signal);
      this.state = 'ready';
      while (!signal.aborted) {
        try {
          if (service.hasPendingIndexWork()) await service.reindexPending(undefined, signal);
        } catch (error) {
          if (signal.aborted) return;
          this.logger.warn('Pending indexing will retry', { error: String(error) });
        }
        await timers.setTimeout(5_000, undefined, { signal, ref: false });
      }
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
        await this.prepare(signal);
        await this.warmOnChange((progress) => service.warmModels(progress));
        await withEmbeddingUpgrade(
          this.config.databasePath,
          SIMPLE_MEMORY_VERSION,
          async () => {
            signal.throwIfAborted();
            await service.upgradeEmbeddingIndex((message) => this.logger.info(message), signal);
          },
          signal,
        );
        signal.throwIfAborted();
        return;
      } catch (error) {
        if (signal.aborted || attempt >= 3) throw error;
        this.logger.warn('Local model preparation will retry', { error: String(error), attempt });
        await timers.setTimeout(30_000 * attempt, undefined, { signal });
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

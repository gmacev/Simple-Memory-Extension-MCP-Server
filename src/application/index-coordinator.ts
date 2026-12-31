import timers from 'node:timers/promises';
import type { AppConfig } from '../config.js';
import type { MemoryRecord } from '../domain/types.js';
import type { Indexer } from '../indexing/indexer.js';
import type { Logger } from '../logger.js';
import type { ModelProgress, ModelReadiness } from '../models/managed-runtime.js';
import type { ModelClient } from '../models/model-client.js';
import {
  configuredEmbeddingProfile,
  type EmbeddingGenerationProgress,
  type MemoryStore,
} from '../storage/memory-store.js';

export class IndexCoordinator {
  private readonly shutdown = new AbortController();
  private worker?: Promise<void>;
  private wake = new AbortController();

  public constructor(
    private readonly config: AppConfig,
    private readonly store: MemoryStore,
    private readonly indexer: Indexer,
    private readonly models: ModelClient,
    private readonly logger: Logger,
    private readonly modelRuntime: ModelReadiness | null = null,
  ) {}

  public runModelTasks(signal: AbortSignal): Promise<void> {
    if (signal.aborted || this.shutdown.signal.aborted) return Promise.resolve();
    try {
      this.models.preloadImports();
    } catch (error) {
      this.logger.warn('Could not start model imports', { error: String(error) });
    }
    return this.runIndexWorker(signal);
  }

  public runIndexWorker(signal?: AbortSignal): Promise<void> {
    this.worker ??= this.drainLoop(
      signal ? AbortSignal.any([signal, this.shutdown.signal]) : this.shutdown.signal,
    );
    return this.worker;
  }

  private async drainLoop(signal: AbortSignal): Promise<void> {
    let startup = true;
    while (!signal.aborted) {
      // Reset before draining so writes made during a drain also skip the next sleep.
      this.wake = new AbortController();
      try {
        this.store.recoverExpiredIndexJobs();
        // Startup also resumes an interrupted embedding generation with no ordinary jobs.
        if (startup || this.hasPendingIndexWork()) await this.reindexPending(undefined, signal);
        startup = false;
      } catch (error) {
        if (signal.aborted) return;
        this.logger.warn('Pending indexing will retry', { error: String(error) });
      }
      const wake = this.wake.signal;
      if (wake.aborted) continue;
      try {
        await timers.setTimeout(5_000, undefined, {
          signal: AbortSignal.any([signal, wake]),
          ref: false,
        });
      } catch (error) {
        if (!signal.aborted && !wake.aborted) throw error;
      }
    }
  }

  private scheduleIndexing(): void {
    this.wake.abort();
    // Managed servers start the worker after preparing the embedding generation.
    if (!this.modelRuntime && !this.worker) {
      setImmediate(() => {
        if (!this.shutdown.signal.aborted) void this.runIndexWorker();
      });
    }
  }

  public async indexWrite(record: MemoryRecord, waitForIndex: boolean): Promise<MemoryRecord> {
    if (record.indexStatus !== 'pending') return record;
    try {
      if (!waitForIndex && this.config.modelsEnabled && this.store.vectorAvailable) {
        this.indexer.indexLexical(record);
        this.scheduleIndexing();
        return record;
      }
      return await this.indexer.indexRevision(record.revision.id, false, record);
    } catch (error) {
      this.logger.error('Revision was stored but indexing failed', {
        memoryId: record.id,
        error: String(error),
      });
      this.store.markIndexStatus(record.revision.id, 'failed', String(error));
      return this.store.revisionForIndex(record.revision.id);
    }
  }

  public async reindexPending(
    createdBefore?: string,
    signal?: AbortSignal,
  ): ReturnType<Indexer['indexPending']> {
    const cancellation = signal ? { signal } : {};
    const ordinary = await this.indexer.indexPending(createdBefore, {
      includeEmbeddingGenerations: false,
      ...cancellation,
    });
    const configuredGeneration = this.store.embeddingGenerationProgress(
      configuredEmbeddingProfile(this.config),
    );
    const recovered =
      this.config.modelsEnabled &&
      configuredGeneration?.isCurrent === true &&
      configuredGeneration.status === 'running'
        ? await this.indexer.indexPending(createdBefore, {
            embeddingGenerationId: configuredGeneration.id,
            ...cancellation,
          })
        : { indexed: 0, failed: 0 };
    const result = {
      indexed: ordinary.indexed + recovered.indexed,
      failed: ordinary.failed + recovered.failed,
    };
    this.store.finishReadyEmbeddingGenerations();
    return result;
  }

  public hasPendingIndexWork(): boolean {
    return (
      (!this.modelRuntime || this.store.acceptsEmbeddingProfile()) &&
      this.store.hasPendingIndexJobs()
    );
  }

  public async reindexAll(): Promise<{ queued: number; indexed: number; failed: number }> {
    const queued = this.store.queueAllCurrentForReindex();
    return { queued, ...(await this.indexer.indexPending()) };
  }

  public async upgradeEmbeddingIndex(
    reportProgress: ModelProgress = () => undefined,
    signal?: AbortSignal,
  ): Promise<{
    required: boolean;
    indexed: number;
    failed: number;
    generation: EmbeddingGenerationProgress;
  }> {
    const configuredProfile = configuredEmbeddingProfile(this.config);
    const existing = this.store.embeddingGenerationProgress(configuredProfile);
    if (existing?.status === 'complete' && existing.isCurrent) {
      reportProgress(
        'Semantic index already matches the configured embedding model; skipping rebuild',
      );
      return { required: false, indexed: 0, failed: 0, generation: existing };
    }

    const revisionCount = this.store.retainedRevisionCount();
    if (!this.config.modelsEnabled && revisionCount > 0) {
      throw new Error(
        'The existing database requires a semantic index upgrade with local models enabled.',
      );
    }

    if (this.config.modelsEnabled) {
      reportProgress(
        'Validating the configured embedding model before changing the semantic index',
        'validating the embedding model for the semantic index',
      );
      const vector = await this.models.embedQuery('Simple Memory embedding migration readiness');
      const actual = await this.models.embeddingProfile();
      if (
        vector.length !== configuredProfile.dimensions ||
        actual.embedding_dimension !== configuredProfile.dimensions ||
        actual.embedding_model !== configuredProfile.model ||
        actual.embedding_revision !== configuredProfile.modelRevision ||
        actual.query_instruction_hash !== configuredProfile.instructionHash
      ) {
        throw new Error(
          `Configured embedding profile does not match the loaded model: expected ${configuredProfile.model}@${configuredProfile.modelRevision} (${String(configuredProfile.dimensions)} dimensions)`,
        );
      }
    }

    signal?.throwIfAborted();
    const prepared = this.store.prepareEmbeddingGeneration(configuredProfile);
    reportProgress(
      prepared.total === 0
        ? 'Semantic index is empty; recording the new embedding generation'
        : `One-time semantic index upgrade: ${String(prepared.total)} revisions require ${configuredProfile.model} embeddings`,
      'updating the semantic index',
    );
    let lastReported = -1;
    const result = this.config.modelsEnabled
      ? await this.indexer.indexPending(undefined, {
          embeddingGenerationId: prepared.id,
          ...(signal ? { signal } : {}),
          onProgress: (indexed, failed) => {
            const completed = prepared.completed + indexed;
            const processed = completed + failed;
            if (processed === prepared.total || processed - lastReported >= 10) {
              lastReported = processed;
              reportProgress(
                `Re-embedding revisions: ${String(completed)}/${String(prepared.total)} complete, ${String(failed)} failed`,
              );
            }
          },
        })
      : { indexed: 0, failed: 0 };
    signal?.throwIfAborted();
    const generation = this.store.finishEmbeddingGeneration(configuredProfile);
    if (generation.status !== 'complete') {
      throw new Error(
        `Semantic index upgrade remains incomplete (${String(generation.failed)} failed, ${String(generation.pending + generation.running)} pending).`,
      );
    }
    reportProgress('Semantic index upgrade complete; future updates will reuse this generation');
    return { required: true, ...result, generation };
  }

  public requestStop(): void {
    this.shutdown.abort();
  }

  public get completion(): Promise<void> | undefined {
    return this.worker;
  }
}

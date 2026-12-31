import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import type { ModelProgress, ModelReadiness } from '../models/managed-runtime.js';
import type { ModelClient } from '../models/model-client.js';
import { configuredEmbeddingProfile, type MemoryStore } from '../storage/memory-store.js';

export class RuntimeDiagnostics {
  public constructor(
    private readonly config: AppConfig,
    private readonly store: MemoryStore,
    private readonly models: ModelClient,
    private readonly modelRuntime: ModelReadiness | null = null,
  ) {}

  public async status(
    probeModels = false,
    options: { administrative?: boolean; includeDetails?: boolean; spaceIds?: string[] } = {},
  ): Promise<Record<string, unknown>> {
    let modelHealth: Awaited<ReturnType<ModelClient['health']>> | undefined;
    let modelError: string | undefined;
    if (probeModels && this.config.modelsEnabled) {
      try {
        this.modelRuntime?.requireReady();
        modelHealth = await this.models.health();
      } catch (error) {
        modelError = String(error);
      }
    }
    const storageStatus = this.store.status(options.spaceIds);
    const modelRuntimeMessage = this.modelRuntime?.message;
    const runtimeStatus = this.modelRuntime
      ? {
          modelRuntime: this.modelRuntime.status,
          ...(modelRuntimeMessage && { modelRuntimeMessage }),
        }
      : {};
    if (!options.includeDetails && !probeModels) {
      const memories = z
        .object({
          total: z.number(),
          active: z.number(),
          archived: z.number(),
          indexed: z.number(),
          lexical_only: z.number(),
        })
        .parse(storageStatus.memories);
      return {
        schemaVersion: storageStatus.schemaVersion,
        vectorAvailable: storageStatus.vectorAvailable,
        memories,
        pendingJobs: storageStatus.pendingJobs,
        runningJobs: storageStatus.runningJobs,
        modelsEnabled: this.config.modelsEnabled,
        ...runtimeStatus,
      };
    }
    if (options.administrative === false) {
      return {
        schemaVersion: storageStatus.schemaVersion,
        vectorAvailable: storageStatus.vectorAvailable,
        memories: storageStatus.memories,
        spaces: storageStatus.spaces,
        revisions: storageStatus.revisions,
        segments: storageStatus.segments,
        stateEvents: storageStatus.stateEvents,
        pendingJobs: storageStatus.pendingJobs,
        runningJobs: storageStatus.runningJobs,
        logicalKeys: storageStatus.logicalKeys,
        merges: storageStatus.merges,
        modelsEnabled: this.config.modelsEnabled,
        ...runtimeStatus,
      };
    }
    const result: Record<string, unknown> = {
      ...storageStatus,
      modelsEnabled: this.config.modelsEnabled,
      ...runtimeStatus,
      serverPid: process.pid,
      modelLauncherPid: this.models.launcherPid,
      modelWorkerPid: this.models.workerPid,
      modelWorkerStarts: this.models.processStarts,
      inferenceScheduler: this.models.schedulerStatus(),
    };
    if (modelHealth) result.modelHealth = modelHealth;
    if (modelError) result.modelError = modelError;
    return result;
  }

  public async readiness(): Promise<ReturnType<MemoryStore['readiness']>> {
    const readiness = this.store.readiness(
      this.config.modelsEnabled,
      configuredEmbeddingProfile(this.config),
    );
    if (!readiness.ready || !this.config.modelsEnabled) return readiness;

    try {
      const health = await this.models.health();
      if (health.status !== 'ok' || !health.embedding_loaded || !health.reranker_loaded) {
        return {
          ...readiness,
          ready: false,
          reasons: [...readiness.reasons, 'model worker is not ready'],
        };
      }
    } catch {
      return {
        ...readiness,
        ready: false,
        reasons: [...readiness.reasons, 'model worker is unavailable'],
      };
    }
    return readiness;
  }

  public async warmModels(
    reportProgress: ModelProgress = () => undefined,
  ): Promise<Record<string, unknown>> {
    reportProgress('Loading the embedding model', 'loading the embedding model');
    const embedding = await this.models.embedQuery('Simple Memory model readiness probe');
    const embeddingProfile = await this.models.embeddingProfile();
    if (
      embedding.length !== this.config.embeddingDimension ||
      embeddingProfile.embedding_dimension !== this.config.embeddingDimension
    ) {
      throw new Error(
        `Embedding model returned ${String(embedding.length)} dimensions; configured dimension is ${String(this.config.embeddingDimension)}`,
      );
    }
    reportProgress(`Embedding model ready (${String(embedding.length)} dimensions)`);
    reportProgress('Loading the reranker model', 'loading the reranker');
    const reranker = await this.models.rerank('memory readiness', [
      'This candidate describes memory readiness.',
    ]);
    reportProgress('Reranker model ready');
    reportProgress('Verifying model runtime health', 'verifying model runtime health');
    return {
      health: await this.models.health(),
      embeddingDimensions: embedding.length,
      rerankerScore: reranker[0] ?? null,
    };
  }
}

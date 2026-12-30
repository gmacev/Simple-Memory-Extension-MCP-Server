import { createHash } from 'node:crypto';
import timers from 'node:timers/promises';
import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import type {
  JsonObject,
  MemoryCreateInput,
  MemoryLinkDirection,
  MemoryListFilters,
  MemoryRecord,
  MemoryReviseInput,
  MemoryTraversalEntry,
  MemoryTraversalOptions,
  MemoryTraversalPage,
  SearchOptions,
  SpaceListFilters,
} from '../domain/types.js';
import type { Indexer } from '../indexing/indexer.js';
import type { Logger } from '../logger.js';
import type { ModelProgress, ModelReadiness } from '../models/managed-runtime.js';
import type { ModelClient } from '../models/model-client.js';
import type { SearchEngine } from '../retrieval/search-engine.js';
import {
  configuredEmbeddingProfile,
  type EmbeddingGenerationProgress,
  type MemoryStore,
} from '../storage/memory-store.js';
import { compileSchema } from '../validation.js';

import { preferenceSuggestions } from './preference-suggestions.js';

const traversalCursorSchema = compileSchema(
  z.object({
    offset: z.number().int().min(1).max(10_000),
    atTime: z.string(),
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
  }),
);

const DEFAULT_TRAVERSAL_LIMIT = 20;
const MAX_TRAVERSAL_LIMIT = 200;
const MAX_TRAVERSAL_OFFSET = 10_000;
const RANKED_TRAVERSAL_CANDIDATES = 500;

function decodeTraversalCursor(cursor: string): z.infer<typeof traversalCursorSchema> {
  try {
    return traversalCursorSchema.parse(
      JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')),
    );
  } catch {
    throw new Error('Invalid memory traversal cursor');
  }
}

function encodeTraversalCursor(offset: number, atTime: string, fingerprint: string): string {
  return Buffer.from(JSON.stringify({ offset, atTime, fingerprint }), 'utf8').toString('base64url');
}

function traversalFingerprint(options: {
  memoryId: string;
  maxDepth: number;
  relations: string[];
  direction: MemoryLinkDirection;
  query: string | undefined;
  readableSpaceIds: string[] | undefined;
}): string {
  return createHash('sha256').update(JSON.stringify(options), 'utf8').digest('hex');
}

function lexicalTraversalScore(query: string, entry: MemoryTraversalEntry): number {
  const normalizedQuery = query.toLocaleLowerCase();
  const text = entry.memory.revision.searchableText.toLocaleLowerCase();
  const queryTerms = [...new Set(normalizedQuery.match(/[\p{L}\p{N}]+/gu) ?? [])];
  const matchingTerms = queryTerms.filter((term) => text.includes(term)).length;
  const overlap = queryTerms.length > 0 ? matchingTerms / queryTerms.length : 0;
  const exact = text.includes(normalizedQuery) ? 1 : 0;
  const distance = 1 / (entry.depth + 1);
  const salience = entry.memory.revision.salience ?? 0.5;
  const confidence = entry.memory.revision.confidence ?? 0.5;
  return exact * 0.35 + overlap * 0.4 + distance * 0.15 + salience * 0.05 + confidence * 0.05;
}

function traversalRerankDocument(entry: MemoryTraversalEntry): string {
  const relations = entry.path.map((step) => step.link.relation).join(' -> ');
  const path = relations ? `Relationship path: ${relations}\n` : '';
  return `${path}${entry.memory.revision.searchableText}`.slice(0, 16_000);
}

export class MemoryService {
  public constructor(
    private readonly config: AppConfig,
    private readonly store: MemoryStore,
    private readonly indexer: Indexer,
    private readonly searchEngine: SearchEngine,
    private readonly models: ModelClient,
    private readonly logger: Logger,
    private readonly modelRuntime: ModelReadiness | null = null,
  ) {}

  public createSpace(input: {
    id?: string;
    name: string;
    description?: string;
    metadata?: JsonObject;
  }): ReturnType<MemoryStore['createSpace']> {
    return this.store.createSpace(input);
  }

  public listSpaces(filters: SpaceListFilters): ReturnType<MemoryStore['listSpaces']> {
    return this.store.listSpaces(filters);
  }

  public spaceState(spaceId: string): ReturnType<MemoryStore['spaceState']> {
    return this.store.spaceState(spaceId);
  }

  public deleteSpace(spaceId: string): ReturnType<MemoryStore['deleteSpace']> {
    return this.store.deleteSpace(spaceId);
  }

  public restoreSpace(spaceId: string): ReturnType<MemoryStore['restoreSpace']> {
    return this.store.restoreSpace(spaceId);
  }

  public memorySpaceId(memoryId: string): string | null {
    return this.store.memorySpaceId(memoryId);
  }

  public linkSpaceIds(linkId: string): ReturnType<MemoryStore['linkSpaceIds']> {
    return this.store.linkSpaceIds(linkId);
  }

  private readonly shutdown = new AbortController();
  private worker?: Promise<void>;
  private wake = new AbortController();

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

  public async createMemory(
    input: MemoryCreateInput,
    actor: string | null = null,
    waitForIndex = false,
  ): Promise<MemoryRecord> {
    return this.indexWrite(this.store.createMemory(input, actor), waitForIndex);
  }

  public async reviseMemory(
    memoryId: string,
    input: MemoryReviseInput,
    expectedRevisionId: string,
    actor: string | null = null,
    waitForIndex = false,
  ): Promise<MemoryRecord> {
    return this.indexWrite(
      this.store.reviseMemory(memoryId, input, expectedRevisionId, actor),
      waitForIndex,
    );
  }

  private async indexWrite(record: MemoryRecord, waitForIndex: boolean): Promise<MemoryRecord> {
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

  public getMemory(
    memoryId: string,
    options: { revisionId?: string; atTime?: string } = {},
  ): MemoryRecord {
    return this.store.getMemory(memoryId, options);
  }

  public getMemoryByLogicalKey(
    spaceId: string,
    logicalKey: string,
    atTime?: string,
  ): ReturnType<MemoryStore['getMemoryByLogicalKey']> {
    return this.store.getMemoryByLogicalKey(spaceId, logicalKey, atTime);
  }

  public readIndexedPassage(memoryId: string, revisionId: string, ref: string) {
    return this.store.readIndexedPassage(memoryId, revisionId, ref);
  }

  public getHistory(memoryId: string): ReturnType<MemoryStore['getHistory']> {
    return this.store.getHistory(memoryId);
  }

  public getHistoryPage(
    memoryId: string,
    options: Parameters<MemoryStore['getHistoryPage']>[1],
  ): ReturnType<MemoryStore['getHistoryPage']> {
    return this.store.getHistoryPage(memoryId, options);
  }

  public async relatedPreferences(memory: MemoryRecord) {
    if (
      memory.revision.kind !== 'user-preference' ||
      memory.state !== 'active' ||
      !this.config.modelsEnabled ||
      !this.store.vectorAvailable ||
      (this.modelRuntime && this.modelRuntime.status !== 'ready')
    )
      return [];
    // A committed write must still succeed if optional review is slow or unavailable.
    const controller = new AbortController();
    try {
      return await Promise.race([
        preferenceSuggestions(memory, this.store, this.models, controller.signal),
        timers.setTimeout(1500, [], { signal: controller.signal }),
      ]);
    } catch {
      this.logger.warn('Preference suggestions unavailable', { memoryId: memory.id });
      return [];
    } finally {
      controller.abort();
    }
  }

  public preferenceIndex(
    spaceId: string,
    shown: string[],
    rankedIds?: string[],
    matches?: Map<string, number>,
  ) {
    return this.store.preferenceIndex(spaceId, shown, rankedIds, matches);
  }

  public listMemories(filters: MemoryListFilters): ReturnType<MemoryStore['listMemories']> {
    return this.store.listMemories(filters);
  }

  public search(options: SearchOptions): ReturnType<SearchEngine['search']> {
    return this.searchEngine.search(options);
  }

  public setState(memoryId: string, state: 'active' | 'archived'): MemoryRecord {
    return this.store.setState(memoryId, state);
  }

  public deleteMemory(memoryId: string): boolean {
    return this.store.deleteMemory(memoryId);
  }

  public mergeMemories(
    input: Parameters<MemoryStore['mergeMemories']>[0],
  ): ReturnType<MemoryStore['mergeMemories']> {
    return this.store.mergeMemories(input);
  }

  public createLink(
    input: Parameters<MemoryStore['createLink']>[0],
  ): ReturnType<MemoryStore['createLink']> {
    return this.store.createLink(input);
  }

  public unlink(linkId: string): ReturnType<MemoryStore['unlink']> {
    return this.store.unlink(linkId);
  }

  public async traverse(options: MemoryTraversalOptions): Promise<MemoryTraversalPage> {
    const cursor = options.cursor ? decodeTraversalCursor(options.cursor) : undefined;
    const maxDepth = Math.max(0, Math.min(options.maxDepth ?? 2, 5));
    const limit = Math.max(
      1,
      Math.min(options.limit ?? DEFAULT_TRAVERSAL_LIMIT, MAX_TRAVERSAL_LIMIT),
    );
    const relations = [
      ...new Set(
        (options.relations ?? [])
          .map((relation) => relation.trim().toLocaleLowerCase())
          .filter(Boolean),
      ),
    ].sort();
    const direction = options.direction ?? 'both';
    const query = options.query?.trim() || undefined;
    const atTime = options.atTime ?? cursor?.atTime ?? new Date().toISOString();
    if (cursor && options.atTime && options.atTime !== cursor.atTime) {
      throw new Error('memory_traverse atTime must remain unchanged while using a cursor');
    }
    const fingerprint = traversalFingerprint({
      memoryId: options.memoryId,
      maxDepth,
      relations,
      direction,
      query,
      readableSpaceIds: options.readableSpaceIds?.toSorted(),
    });
    if (cursor && cursor.fingerprint !== fingerprint) {
      throw new Error('memory_traverse filters must remain unchanged while using a cursor');
    }
    const offset = cursor?.offset ?? 0;
    const requestedResults = query
      ? RANKED_TRAVERSAL_CANDIDATES + 1
      : Math.min(offset + limit + 1, MAX_TRAVERSAL_OFFSET + 1);
    const traversed = this.store.traverseCandidates({
      memoryId: options.memoryId,
      maxDepth,
      atTime,
      relations,
      direction,
      maxResults: requestedResults,
      ...(options.readableSpaceIds !== undefined
        ? { readableSpaceIds: options.readableSpaceIds }
        : {}),
    });
    let degraded = false;
    let degradationReason: string | undefined;
    let candidates = query
      ? traversed.items.slice(0, RANKED_TRAVERSAL_CANDIDATES)
      : traversed.items;
    const exceededRankedCandidateLimit = Boolean(
      query && (traversed.items.length > RANKED_TRAVERSAL_CANDIDATES || traversed.truncated),
    );

    if (query) {
      const root = candidates.find((entry) => entry.depth === 0);
      const connected = candidates.filter((entry) => entry.depth > 0);
      for (const entry of candidates) {
        entry.relevanceScore = lexicalTraversalScore(query, entry);
      }
      const rerankSet = [...connected]
        .sort(
          (left, right) =>
            (right.relevanceScore ?? 0) - (left.relevanceScore ?? 0) ||
            left.depth - right.depth ||
            left.memory.id.localeCompare(right.memory.id),
        )
        .slice(0, this.config.rerankCandidates);
      if (rerankSet.length > 0) {
        try {
          if (!this.config.modelsEnabled) throw new Error('Model inference is disabled');
          this.modelRuntime?.requireReady();
          const scores = await this.models.rerank(
            query,
            rerankSet.map((entry) => traversalRerankDocument(entry)),
          );
          rerankSet.forEach((entry, index) => {
            const rerankerScore = scores[index];
            if (rerankerScore === undefined) return;
            entry.rerankerScore = rerankerScore;
            entry.relevanceScore = (entry.relevanceScore ?? 0) * 0.4 + rerankerScore * 0.6;
          });
        } catch (error) {
          degraded = true;
          degradationReason = `Graph reranking unavailable: ${String(error)}`;
          this.logger.warn('Graph traversal degraded to lexical ranking', {
            error: String(error),
          });
        }
      }
      connected.sort(
        (left, right) =>
          (right.relevanceScore ?? 0) - (left.relevanceScore ?? 0) ||
          left.depth - right.depth ||
          left.memory.id.localeCompare(right.memory.id),
      );
      candidates = root ? [root, ...connected] : connected;
      for (const entry of candidates) {
        if (entry.relevanceScore !== undefined) {
          entry.relevanceScore = Math.round(entry.relevanceScore * 1_000_000) / 1_000_000;
        }
        if (entry.rerankerScore !== undefined) {
          entry.rerankerScore = Math.round(entry.rerankerScore * 1_000_000) / 1_000_000;
        }
      }
    }

    const items = candidates.slice(offset, offset + limit);
    const consumed = offset + items.length;
    const hasMore =
      items.length > 0 &&
      consumed < MAX_TRAVERSAL_OFFSET &&
      (consumed < candidates.length || traversed.truncated);
    const page: MemoryTraversalPage = {
      items,
      nextCursor: hasMore ? encodeTraversalCursor(consumed, atTime, fingerprint) : null,
      truncated: hasMore || traversed.truncated || exceededRankedCandidateLimit,
      atTime,
      degraded,
    };
    if (query) page.query = query;
    if (degradationReason) page.degradationReason = degradationReason;
    return page;
  }

  public recordFeedback(
    input: Parameters<MemoryStore['recordFeedback']>[0],
  ): ReturnType<MemoryStore['recordFeedback']> {
    return this.store.recordFeedback(input);
  }

  public listFeedback(
    filters: Parameters<MemoryStore['listFeedback']>[0],
  ): ReturnType<MemoryStore['listFeedback']> {
    return this.store.listFeedback(filters);
  }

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

  public migrationStatus(): ReturnType<MemoryStore['migrationStatus']> {
    return this.store.migrationStatus();
  }

  public hasPendingIndexWork(): boolean {
    return (
      (!this.modelRuntime || this.store.acceptsEmbeddingProfile()) &&
      this.store.hasPendingIndexJobs()
    );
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

  public exportSnapshot(): ReturnType<MemoryStore['exportSnapshot']> {
    return this.store.exportSnapshot();
  }

  public compact(): void {
    this.store.compact();
  }

  public purgeDeleted(): number {
    return this.store.purgeDeleted();
  }

  public async close(): Promise<void> {
    await this.stopModels();
    await this.worker;
    this.store.close();
  }

  public stopModels(): Promise<void> {
    this.shutdown.abort();
    return this.models.stop();
  }
}

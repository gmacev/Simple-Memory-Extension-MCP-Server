import timers from 'node:timers/promises';
import type { AppConfig } from '../config.js';
import type {
  JsonObject,
  MemoryCreateInput,
  MemoryListFilters,
  MemoryRecord,
  MemoryReviseInput,
  MemoryTraversalOptions,
  SearchOptions,
  SpaceListFilters,
} from '../domain/types.js';
import type { Indexer } from '../indexing/indexer.js';
import type { Logger } from '../logger.js';
import type { ModelProgress, ModelReadiness } from '../models/managed-runtime.js';
import type { ModelClient } from '../models/model-client.js';
import type { SearchEngine } from '../retrieval/search-engine.js';
import type { MemoryStore } from '../storage/memory-store.js';
import { IndexCoordinator } from './index-coordinator.js';
import { preferenceSuggestions } from './preference-suggestions.js';
import { RuntimeDiagnostics } from './runtime-diagnostics.js';
import { MemoryTraversal } from './traversal.js';

export class MemoryService {
  private readonly indexing: IndexCoordinator;
  private readonly traversal: MemoryTraversal;
  private readonly diagnostics: RuntimeDiagnostics;
  public constructor(
    private readonly config: AppConfig,
    private readonly store: MemoryStore,
    indexer: Indexer,
    private readonly searchEngine: SearchEngine,
    private readonly models: ModelClient,
    private readonly logger: Logger,
    private readonly modelRuntime: ModelReadiness | null = null,
  ) {
    this.indexing = new IndexCoordinator(config, store, indexer, models, logger, modelRuntime);
    this.traversal = new MemoryTraversal(config, store, models, logger, modelRuntime);
    this.diagnostics = new RuntimeDiagnostics(config, store, models, modelRuntime);
  }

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

  public runModelTasks(signal: AbortSignal) {
    return this.indexing.runModelTasks(signal);
  }

  public runIndexWorker(signal?: AbortSignal) {
    return this.indexing.runIndexWorker(signal);
  }

  public async createMemory(
    input: MemoryCreateInput,
    actor: string | null = null,
    waitForIndex = false,
  ): Promise<MemoryRecord> {
    return this.indexing.indexWrite(this.store.createMemory(input, actor), waitForIndex);
  }

  public async reviseMemory(
    memoryId: string,
    input: MemoryReviseInput,
    expectedRevisionId: string,
    actor: string | null = null,
    waitForIndex = false,
  ): Promise<MemoryRecord> {
    return this.indexing.indexWrite(
      this.store.reviseMemory(memoryId, input, expectedRevisionId, actor),
      waitForIndex,
    );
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

  public traverse(options: MemoryTraversalOptions) {
    return this.traversal.traverse(options);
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

  public status(...args: Parameters<RuntimeDiagnostics['status']>) {
    return this.diagnostics.status(...args);
  }

  public readiness() {
    return this.diagnostics.readiness();
  }

  public warmModels(reportProgress?: ModelProgress) {
    return this.diagnostics.warmModels(reportProgress);
  }

  public migrationStatus(): ReturnType<MemoryStore['migrationStatus']> {
    return this.store.migrationStatus();
  }

  public hasPendingIndexWork(): boolean {
    return this.indexing.hasPendingIndexWork();
  }

  public reindexPending(createdBefore?: string, signal?: AbortSignal) {
    return this.indexing.reindexPending(createdBefore, signal);
  }

  public reindexAll() {
    return this.indexing.reindexAll();
  }

  public upgradeEmbeddingIndex(reportProgress?: ModelProgress, signal?: AbortSignal) {
    return this.indexing.upgradeEmbeddingIndex(reportProgress, signal);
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
    try {
      await this.stopModels();
      await this.indexing.completion;
    } finally {
      await this.store.close();
    }
  }

  public stopModels(): Promise<void> {
    this.indexing.requestStop();
    return this.models.stop();
  }
}

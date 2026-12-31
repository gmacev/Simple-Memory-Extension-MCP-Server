import { mkdirSync } from 'node:fs';
import path from 'node:path';
import type { AppConfig } from '../config.js';
import type {
  MemoryFeedbackInput,
  MemoryFeedbackListFilters,
  MemoryMergeInput,
  TimeWindow,
} from '../domain/types.js';
import type { Logger } from '../logger.js';
import {
  type CandidateFilters,
  CandidateQueries,
  type CandidateRequest,
  type RankedSegment,
} from './candidate-queries.js';
import { EmbeddingGenerations } from './embedding-generations.js';
import type { EmbeddingIndexProfile } from './embedding-profile.js';
import { Feedback } from './feedback.js';
import { IndexJobs } from './index-jobs.js';
import { IndexStorage } from './index-storage.js';
import { Links } from './links.js';
import { MemoryReads } from './memory-reads.js';
import { MemoryWrites } from './memory-writes.js';
import { applyMigrations, type MigrationStatus } from './migrations/index.js';
import { RecordMappers } from './record-mappers.js';
import { parseObject } from './row-schemas.js';
import { SearchWorker, SearchWorkerUnavailable } from './search-worker.js';
import { Spaces } from './spaces.js';
import { loadVectorExtension, openDatabase } from './sqlite.js';
import { type Row, SqliteSession } from './sqlite-session.js';
import { now, optionalString } from './values.js';

export {
  configuredEmbeddingProfile,
  type EmbeddingGenerationProgress,
  type EmbeddingIndexProfile,
  embeddingProfileId,
} from './embedding-profile.js';
export type { ClaimedIndexJob } from './index-jobs.js';

// Public storage facade. All modules below operate on the same writer session.
export class MemoryStore {
  private readonly sql: SqliteSession;
  private readonly candidates: CandidateQueries;
  private readonly spaces: Spaces;
  private readonly records: RecordMappers;
  private readonly reads: MemoryReads;
  private readonly writes: MemoryWrites;
  private readonly indexing: IndexStorage;
  private readonly jobs: IndexJobs;
  private readonly generations: EmbeddingGenerations;
  private readonly links: Links;
  private readonly feedback: Feedback;
  private searchWorker: SearchWorker | null;
  private readonly migrations: MigrationStatus;

  private get database() {
    return this.sql.database;
  }

  public get vectorAvailable() {
    return this.sql.vectorAvailable;
  }

  public constructor(
    private readonly config: AppConfig,
    private readonly logger: Logger,
    claimOwner: string | null = null,
    useSearchWorker = false,
  ) {
    mkdirSync(path.dirname(config.databasePath), { recursive: true });
    const database = openDatabase(config.databasePath);
    if (!database.prepare("SELECT 1 FROM pragma_module_list WHERE name = 'fts5'").get()) {
      database.close();
      throw new Error(
        'Simple Memory requires a Node.js build with SQLite FTS5 (Node 22.16+ or 24+).',
      );
    }
    database.exec('PRAGMA journal_mode = WAL');
    database.exec('PRAGMA foreign_keys = ON');
    database.exec('PRAGMA temp_store = MEMORY');
    database.exec('PRAGMA cache_size = -16000');
    let extension: string | null = null;
    try {
      extension = loadVectorExtension(database);
    } catch (error) {
      logger.warn('sqlite-vec unavailable; semantic search will degrade', {
        error: String(error),
      });
    }
    this.sql = new SqliteSession(database, !!extension);
    this.candidates = new CandidateQueries(this.sql);
    this.spaces = new Spaces(this.sql);
    this.records = new RecordMappers(this.sql);
    this.reads = new MemoryReads(this.sql, this.spaces, this.records);
    this.writes = new MemoryWrites(this.sql, this.spaces, this.records, this.reads);
    this.indexing = new IndexStorage(this.sql, this.reads, config);
    this.jobs = new IndexJobs(this.sql, this.indexing, config, claimOwner);
    this.generations = new EmbeddingGenerations(this.sql, this.jobs, this.indexing);
    this.links = new Links(this.sql, this.spaces, this.reads);
    this.feedback = new Feedback(this.sql, this.records);
    this.searchWorker =
      useSearchWorker && config.databasePath !== ':memory:'
        ? new SearchWorker({ databasePath: config.databasePath, extension })
        : null;
    this.migrations = applyMigrations(this.database, config.databasePath, this.logger);
    this.jobs.recoverExpiredIndexJobs();
    this.spaces.ensureDefaultSpace();
    if (this.vectorAvailable) {
      const initializedCurrentVectors = this.indexing.ensureVectorTables();
      if (initializedCurrentVectors) {
        this.logger.info('Initialized current-revision vector index');
      }
    }
    // Older releases completed timed-out jobs. Only revive the latest ordinary
    // job of each current lexical revision, never an old or superseded attempt.
    if (this.jobs.canRetryEmbeddings && this.indexing.acceptsEmbeddingProfile()) {
      this.jobs.retryLexicalIndexJobs();
    }
    this.database.exec('PRAGMA optimize = 0x10002');
  }

  public createSpace(...args: Parameters<Spaces['createSpace']>) {
    return this.spaces.createSpace(...args);
  }

  public listSpaces(...args: Parameters<Spaces['listSpaces']>) {
    return this.spaces.listSpaces(...args);
  }

  public spaceState(spaceId: string) {
    return this.spaces.spaceState(spaceId);
  }

  public deleteSpace(spaceId: string) {
    return this.spaces.deleteSpace(spaceId);
  }

  public restoreSpace(spaceId: string) {
    return this.spaces.restoreSpace(spaceId);
  }

  public memorySpaceId(memoryId: string) {
    return this.spaces.memorySpaceId(memoryId);
  }

  public getMemory(...args: Parameters<MemoryReads['getMemory']>) {
    return this.reads.getMemory(...args);
  }

  public isStablePassage(segment: RankedSegment) {
    return this.reads.isStablePassage(segment);
  }

  public hasRunningIndexJob(revisionId: string) {
    return this.reads.hasRunningIndexJob(revisionId);
  }

  public readIndexedPassage(...args: Parameters<MemoryReads['readIndexedPassage']>) {
    return this.reads.readIndexedPassage(...args);
  }

  public getMemoryByLogicalKey(...args: Parameters<MemoryReads['getMemoryByLogicalKey']>) {
    return this.reads.getMemoryByLogicalKey(...args);
  }

  public getMemoriesByRevisionIds(...args: Parameters<MemoryReads['getMemoriesByRevisionIds']>) {
    return this.reads.getMemoriesByRevisionIds(...args);
  }

  public getHistory(memoryId: string) {
    return this.reads.getHistory(memoryId);
  }

  public getHistoryPage(...args: Parameters<MemoryReads['getHistoryPage']>) {
    return this.reads.getHistoryPage(...args);
  }

  public preferenceExcerpts(...args: Parameters<MemoryReads['preferenceExcerpts']>) {
    return this.reads.preferenceExcerpts(...args);
  }

  public preferenceIndex(...args: Parameters<MemoryReads['preferenceIndex']>) {
    return this.reads.preferenceIndex(...args);
  }

  public listMemories(...args: Parameters<MemoryReads['listMemories']>) {
    return this.reads.listMemories(...args);
  }

  public createMemory(...args: Parameters<MemoryWrites['createMemory']>) {
    return this.writes.createMemory(...args);
  }

  public reviseMemory(...args: Parameters<MemoryWrites['reviseMemory']>) {
    return this.writes.reviseMemory(...args);
  }

  public setState(...args: Parameters<MemoryWrites['setState']>) {
    return this.writes.setState(...args);
  }

  public mergeMemories(input: MemoryMergeInput) {
    return this.writes.mergeMemories(input);
  }

  public deleteMemory(memoryId: string) {
    return this.writes.deleteMemory(memoryId);
  }

  public purgeDeleted() {
    return this.writes.purgeDeleted();
  }

  public ensureModelProfile(...args: Parameters<IndexStorage['ensureModelProfile']>) {
    return this.indexing.ensureModelProfile(...args);
  }

  public indexSegments(...args: Parameters<IndexStorage['indexSegments']>) {
    return this.indexing.indexSegments(...args);
  }

  public indexVectors(...args: Parameters<IndexStorage['indexVectors']>) {
    return this.indexing.indexVectors(...args);
  }

  public acceptsEmbeddingProfile(...args: Parameters<IndexStorage['acceptsEmbeddingProfile']>) {
    return this.indexing.acceptsEmbeddingProfile(...args);
  }

  public revisionForIndex(revisionId: string) {
    return this.indexing.revisionForIndex(revisionId);
  }

  public segmentsForRevision(revisionId: string) {
    return this.indexing.segmentsForRevision(revisionId);
  }

  public markIndexStatus(...args: Parameters<IndexJobs['markIndexStatus']>) {
    return this.jobs.markIndexStatus(...args);
  }

  public deferIndexJob(revisionId: string) {
    return this.jobs.deferIndexJob(revisionId);
  }

  public recoverExpiredIndexJobs() {
    return this.jobs.recoverExpiredIndexJobs();
  }

  public hasPendingIndexJobs() {
    return this.jobs.hasPendingIndexJobs();
  }

  public markRevisionIndexRunning(revisionId: string) {
    return this.jobs.markRevisionIndexRunning(revisionId);
  }

  public failClaimedIndexJob(...args: Parameters<IndexJobs['failClaimedIndexJob']>) {
    return this.jobs.failClaimedIndexJob(...args);
  }

  public releaseClaimedIndexJob(jobId: string) {
    return this.jobs.releaseClaimedIndexJob(jobId);
  }

  public claimNextPendingRevision(...args: Parameters<IndexJobs['claimNextPendingRevision']>) {
    return this.jobs.claimNextPendingRevision(...args);
  }

  public embeddingGenerationProgress(
    ...args: Parameters<EmbeddingGenerations['embeddingGenerationProgress']>
  ) {
    return this.generations.embeddingGenerationProgress(...args);
  }

  public prepareEmbeddingGeneration(profile: EmbeddingIndexProfile) {
    return this.generations.prepareEmbeddingGeneration(profile);
  }

  public finishEmbeddingGeneration(profile: EmbeddingIndexProfile) {
    return this.generations.finishEmbeddingGeneration(profile);
  }

  public finishReadyEmbeddingGenerations() {
    return this.generations.finishReadyEmbeddingGenerations();
  }

  public queueAllCurrentForReindex() {
    return this.jobs.queueAllCurrentForReindex();
  }

  public linkSpaceIds(linkId: string) {
    return this.links.linkSpaceIds(linkId);
  }

  public createLink(...args: Parameters<Links['createLink']>) {
    return this.links.createLink(...args);
  }

  public unlink(linkId: string) {
    return this.links.unlink(linkId);
  }

  public linksFor(...args: Parameters<Links['linksFor']>) {
    return this.links.linksFor(...args);
  }

  public traverseCandidates(...args: Parameters<Links['traverseCandidates']>) {
    return this.links.traverseCandidates(...args);
  }

  public recordFeedback(input: MemoryFeedbackInput) {
    return this.feedback.recordFeedback(input);
  }

  public listFeedback(filters: MemoryFeedbackListFilters) {
    return this.feedback.listFeedback(filters);
  }

  public queryCandidates(...args: Parameters<CandidateQueries['queryCandidates']>) {
    return this.candidates.queryCandidates(...args);
  }

  public exactCandidates(...args: Parameters<CandidateQueries['exactCandidates']>) {
    return this.candidates.exactCandidates(...args);
  }

  public lexicalCandidates(...args: Parameters<CandidateQueries['lexicalCandidates']>) {
    return this.candidates.lexicalCandidates(...args);
  }

  public phraseCandidates(...args: Parameters<CandidateQueries['phraseCandidates']>) {
    return this.candidates.phraseCandidates(...args);
  }

  public semanticCandidates(...args: Parameters<CandidateQueries['semanticCandidates']>) {
    return this.candidates.semanticCandidates(...args);
  }

  public async readCandidates(request: CandidateRequest): Promise<RankedSegment[]> {
    if (this.searchWorker) {
      try {
        const rows = await this.searchWorker.read(request);
        if (rows !== null) return rows;
      } catch (error) {
        if (!(error instanceof SearchWorkerUnavailable)) throw error;
        if (this.searchWorker) {
          this.logger.warn('Search reader unavailable, using local queries', {
            error: String(error),
          });
          this.searchWorker = null;
        }
      }
    }
    if (request.kind === 'temporal') {
      return this.temporalCandidates(
        request.query,
        request.filters,
        request.windows,
        request.limit,
      );
    }
    return (await this.candidates.queryCandidates(request)) ?? [];
  }

  public temporalCandidates(
    query: string,
    filters: CandidateFilters,
    windows: TimeWindow[],
    limit: number,
  ): RankedSegment[] {
    return (
      this.candidates.queryTemporal(query, filters, windows, limit, (id) =>
        this.indexing.projectSegmentTimes(id),
      ) ?? []
    );
  }

  public status(spaceIds?: string[]): Row {
    const scopedParameters = spaceIds ?? [];
    const scopedWhere = (column: string): string => {
      if (spaceIds === undefined) return '';
      if (spaceIds.length === 0) return ' WHERE 0 = 1';
      return ` WHERE ${column} IN (${spaceIds.map(() => '?').join(',')})`;
    };
    const scopedAnd = (column: string): string => {
      if (spaceIds === undefined) return '';
      if (spaceIds.length === 0) return ' AND 0 = 1';
      return ` AND ${column} IN (${spaceIds.map(() => '?').join(',')})`;
    };
    const counts = this.sql.requireRow(
      `SELECT
          COUNT(*) AS total,
          COALESCE(SUM(CASE WHEN state = 'active' THEN 1 ELSE 0 END), 0) AS active,
          COALESCE(SUM(CASE WHEN state = 'archived' THEN 1 ELSE 0 END), 0) AS archived,
          COALESCE(SUM(CASE WHEN state = 'deleted' THEN 1 ELSE 0 END), 0) AS deleted,
          COALESCE(SUM(CASE WHEN index_status = 'ready' THEN 1 ELSE 0 END), 0) AS indexed,
          COALESCE(SUM(CASE WHEN index_status = 'lexical-only' THEN 1 ELSE 0 END), 0) AS lexical_only
         FROM memories${scopedWhere('space_id')}`,
      ...scopedParameters,
    );
    const spaceCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count FROM spaces${scopedWhere('id')}`,
      ...scopedParameters,
    );
    const revisionCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count
       FROM memory_revisions revision
       JOIN memories memory ON memory.id = revision.memory_id${scopedWhere('memory.space_id')}`,
      ...scopedParameters,
    );
    const segmentCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count FROM memory_segments${scopedWhere('space_id')}`,
      ...scopedParameters,
    );
    const modelProfileCount = this.sql.requireRow('SELECT COUNT(*) AS count FROM model_profiles');
    const stateEventCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count
       FROM memory_state_events event
       JOIN memories memory ON memory.id = event.memory_id${scopedWhere('memory.space_id')}`,
      ...scopedParameters,
    );
    const jobs = this.sql.requireRow(
      `SELECT COUNT(*) FILTER (WHERE job.status = 'pending') AS pending,
              COUNT(*) FILTER (WHERE job.status = 'running') AS running
       FROM index_jobs job
       JOIN memory_revisions revision ON revision.id = job.revision_id
       JOIN memories memory ON memory.id = revision.memory_id
       WHERE job.status IN ('pending', 'running')${scopedAnd('memory.space_id')}`,
      ...scopedParameters,
    );
    const logicalKeyCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count FROM memories
       WHERE logical_key IS NOT NULL${scopedAnd('space_id')}`,
      ...scopedParameters,
    );
    const mergeOperationCount = this.sql.requireRow(
      `SELECT COUNT(*) AS count FROM memory_merge_operations${scopedWhere('space_id')}`,
      ...scopedParameters,
    );
    const redirectCounts = this.sql.requireRow(
      `SELECT COUNT(*) AS events, COUNT(DISTINCT redirect.source_memory_id) AS current
       FROM memory_redirect_events redirect
       JOIN memories memory ON memory.id = redirect.source_memory_id${scopedWhere('memory.space_id')}`,
      ...scopedParameters,
    );
    return {
      database: this.config.databasePath,
      schemaVersion: this.migrations.toVersion,
      vectorAvailable: this.vectorAvailable,
      memories: counts,
      spaces: Number(spaceCount.count),
      revisions: Number(revisionCount.count),
      segments: Number(segmentCount.count),
      stateEvents: Number(stateEventCount.count),
      modelProfiles: Number(modelProfileCount.count),
      pendingJobs: Number(jobs.pending),
      runningJobs: Number(jobs.running),
      logicalKeys: Number(logicalKeyCount.count),
      merges: {
        operations: Number(mergeOperationCount.count),
        currentRedirects: Number(redirectCounts.current),
        redirectEvents: Number(redirectCounts.events),
      },
    };
  }

  public readiness(
    modelsEnabled: boolean,
    profile: EmbeddingIndexProfile,
  ): {
    ready: boolean;
    database: 'ok';
    schemaVersion: number;
    vectorAvailable: boolean;
    reasons: string[];
  } {
    this.sql.requireRow('SELECT 1 AS ok');
    const reasons: string[] = [];
    if (modelsEnabled && !this.vectorAvailable)
      reasons.push('semantic vector extension unavailable');
    if (modelsEnabled && this.vectorAvailable) {
      const generation = this.generations.embeddingGenerationProgress(profile);
      if (!generation?.isCurrent || generation.status !== 'complete') {
        reasons.push('semantic index generation is not current');
      }
    }
    return {
      ready: reasons.length === 0,
      database: 'ok',
      schemaVersion: this.migrations.toVersion,
      vectorAvailable: this.vectorAvailable,
      reasons,
    };
  }

  public migrationStatus(): MigrationStatus {
    return {
      ...this.migrations,
      applied: this.migrations.applied.map((migration) => ({ ...migration })),
    };
  }

  public retainedRevisionCount(): number {
    return Number(this.sql.requireRow('SELECT COUNT(*) AS count FROM memory_revisions').count);
  }

  public exportSnapshot(): Row {
    const memoryIds = this.sql
      .allRows('SELECT id FROM memories ORDER BY created_at, id')
      .map((row) => String(row.id));
    const links = this.sql
      .allRows('SELECT * FROM memory_links ORDER BY created_at, id')
      .map((row) => this.links.linkFromRow(row));
    const feedback = this.sql
      .allRows('SELECT * FROM memory_feedback ORDER BY created_at, id')
      .map((row) => this.records.feedbackFromRow(row));
    const stateEvents = this.sql
      .allRows('SELECT * FROM memory_state_events ORDER BY recorded_at, memory_id, event_number')
      .map((row) => ({
        id: String(row.id),
        memoryId: String(row.memory_id),
        eventNumber: Number(row.event_number),
        state: String(row.state),
        recordedAt: String(row.recorded_at),
      }));
    const mergeOperations = this.sql
      .allRows('SELECT * FROM memory_merge_operations ORDER BY created_at, id')
      .map((operation) => ({
        id: String(operation.id),
        spaceId: String(operation.space_id),
        canonicalMemoryId: String(operation.canonical_memory_id),
        canonicalRevisionId: String(operation.canonical_revision_id),
        actorId: optionalString(operation.actor_id),
        reason: optionalString(operation.reason),
        metadata: parseObject(operation.metadata_json),
        createdAt: String(operation.created_at),
        members: this.sql
          .allRows(
            `SELECT duplicate_memory_id, duplicate_revision_id FROM memory_merge_members
         WHERE operation_id = ? ORDER BY duplicate_memory_id`,
            String(operation.id),
          )
          .map((member) => ({
            memoryId: String(member.duplicate_memory_id),
            revisionId: String(member.duplicate_revision_id),
          })),
      }));
    const redirectEvents = this.sql
      .allRows('SELECT * FROM memory_redirect_events ORDER BY created_at, id')
      .map((redirect) => ({
        id: String(redirect.id),
        sourceMemoryId: String(redirect.source_memory_id),
        canonicalMemoryId: String(redirect.canonical_memory_id),
        operationId: String(redirect.operation_id),
        direct: Number(redirect.direct) === 1,
        createdAt: String(redirect.created_at),
      }));
    return {
      exportedAt: now(),
      spaces: this.sql
        .allRows('SELECT * FROM spaces ORDER BY created_at, id')
        .map((space) => this.spaces.spaceFromRow(space)),
      memories: memoryIds.map((memoryId) => {
        const memory = this.reads.getMemory(memoryId, { includeDeletedSpace: true });
        return {
          ...memory,
          history: this.reads.getHistory(memory.id),
        };
      }),
      links,
      feedback,
      stateEvents,
      mergeOperations,
      redirectEvents,
    };
  }

  public compact(): void {
    this.database.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    this.database.exec('VACUUM');
  }

  public async close(): Promise<void> {
    if (this.searchWorker) await this.searchWorker.close();
    if (!this.database.isOpen) return;
    try {
      this.database.exec('PRAGMA optimize');
    } finally {
      this.database.close();
    }
  }
}

import { createHash, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import path from 'node:path';
import type { DatabaseSync, SQLInputValue, SQLOutputValue, StatementSync } from 'node:sqlite';
import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import { MemoryIdentityConflictError } from '../domain/errors.js';
import { contentHash, parseJsonValue, stableStringify } from '../domain/json.js';
import { validatePreference, validTopic } from '../domain/preferences.js';
import type {
  ContentFeedbackSignal,
  FeedbackStatus,
  FeedbackSummary,
  IndexStatus,
  JsonObject,
  LogicalMemoryResolution,
  MemoryCreateInput,
  MemoryFeedback,
  MemoryFeedbackInput,
  MemoryFeedbackListFilters,
  MemoryFeedbackListPage,
  MemoryHistoryPage,
  MemoryHistoryRevision,
  MemoryInput,
  MemoryLink,
  MemoryLinkDirection,
  MemoryListFilters,
  MemoryListPage,
  MemoryMergeInput,
  MemoryMergeResult,
  MemoryRecord,
  MemoryReviseInput,
  MemoryRevision,
  MemorySearchRecord,
  MemorySearchRevision,
  MemoryState,
  MemorySummaryRecord,
  MemoryTraversalEntry,
  MemoryTraversalPathStep,
  SegmentRecord,
  SourceInput,
  SpaceListFilters,
  SpaceListPage,
  SpaceRecord,
  SpaceState,
  TimeWindow,
} from '../domain/types.js';
import { flatten, searchableProjection } from '../indexing/projector.js';
import type { Logger } from '../logger.js';
import { serverLeaseEnded } from '../operations/database-runtime.js';
import { passageRef } from '../retrieval/passage-ref.js';
import { passageText, segmentTimes } from '../retrieval/temporal.js';
import { compileSchema } from '../validation.js';
import { applyMigrations, type MigrationStatus } from './migrations/index.js';
import { loadVectorExtension, openDatabase, transaction } from './sqlite.js';

// Keep lexical results available while the ordinary queue retries transient inference failures.
const RETRYABLE_INDEX_JOB = `embedding_generation_id IS NULL AND attempts < 3 AND (
  error GLOB 'InferenceQueueTimeoutError:*' OR error GLOB 'InferenceExecutionTimeoutError:*'
  OR error GLOB 'InferenceCapacityError:*'
)`;
const INDEX_JOB_DUE = `status = 'pending' AND (error IS NULL OR (? AND
  julianday(updated_at) + (CASE WHEN attempts <= 1 THEN 30 ELSE 120 END) / 86400.0 <= julianday('now')))`;

type Row = Record<string, unknown>;

export interface RankedSegment {
  originalText?: string;
  timeMatch?: TimeWindow & { basis: 'content' | 'observed' };
  segmentId: string;
  memoryId: string;
  revisionId: string;
  text: string;
  path: string;
  rankValue: number;
}

export interface EmbeddingIndexProfile {
  provider: string;
  model: string;
  modelRevision: string;
  dimensions: number;
  instructionHash: string;
}

export interface EmbeddingGenerationProgress {
  id: string;
  status: 'pending' | 'running' | 'complete' | 'failed';
  isCurrent: boolean;
  total: number;
  completed: number;
  pending: number;
  running: number;
  failed: number;
  requiresRebuild: boolean;
}

export interface ClaimedIndexJob {
  id: string;
  revisionId: string;
  embeddingGenerationId: string | null;
}

interface CandidateFilters {
  spaceIds?: string[];
  states?: MemoryState[];
  kinds?: string[];
  tags?: string[];
  minConfidence?: number;
  minSalience?: number;
  atTime?: string;
  validAt?: string;
}

interface CandidateClauses {
  sql: string;
  parameters: SQLInputValue[];
}

interface RevisionRelations {
  sourcesByRevisionId: Map<string, SourceInput[]>;
  tagsByRevisionId: Map<string, string[]>;
}

interface MemoryIdentityInfo {
  logicalKey: string | null;
  canonicalMemoryId: string | null;
  mergedMemoryCount: number;
}

export function embeddingProfileId(input: EmbeddingIndexProfile): string {
  return createHash('sha256')
    .update(
      stableStringify({
        dimensions: input.dimensions,
        instructionHash: input.instructionHash,
        model: input.model,
        modelRevision: input.modelRevision,
        provider: input.provider,
      }),
    )
    .digest('hex');
}

export function configuredEmbeddingProfile(config: AppConfig): EmbeddingIndexProfile {
  return {
    provider: 'huggingface',
    model: config.embeddingModel,
    modelRevision: config.embeddingRevision,
    dimensions: config.embeddingDimension,
    instructionHash: createHash('sha256').update(config.queryInstruction).digest('hex'),
  };
}

function float32Buffer(vector: ArrayLike<number>): Buffer {
  if (vector instanceof Float32Array) {
    return Buffer.from(vector.buffer, vector.byteOffset, vector.byteLength);
  }
  const values = Float32Array.from(vector);
  return Buffer.from(values.buffer, values.byteOffset, values.byteLength);
}

const contentFeedbackSignals = [
  'verified',
  'correct',
  'incorrect',
  'stale',
  'contradicted',
] as const;
const retrievalFeedbackSignals = ['relevant', 'irrelevant', 'helpful', 'not_helpful'] as const;
const VECTOR_UNBOUNDED_FUTURE = '9999-12-31T23:59:59.999Z';
const CURRENT_VECTOR_INITIAL_K = 100;
const CURRENT_VECTOR_MAX_K = 2_000;
const MAX_CACHED_STATEMENTS = 512;
const memoryStateSchema = z.enum(['active', 'archived', 'deleted']);
const memoryIndexStatusSchema = z.enum(['pending', 'ready', 'lexical-only', 'failed']);
const contentFeedbackSignalSchema = z.enum(contentFeedbackSignals);
const retrievalFeedbackSignalSchema = z.enum(retrievalFeedbackSignals);
const feedbackScopeSchema = z.enum(['content', 'retrieval']);
const feedbackActorTypeSchema = z.enum(['user', 'agent', 'system', 'external']);
const storedFeedbackScopeSchema = z.enum(['legacy', 'content', 'retrieval']);

const latestContentSignal = `(SELECT feedback.signal FROM memory_feedback feedback
        WHERE feedback.revision_id = r.id
          AND feedback.scope = 'content'
          AND feedback.signal IN ('verified', 'correct', 'incorrect', 'stale', 'contradicted')
        ORDER BY feedback.created_at DESC, feedback.id DESC LIMIT 1)`;

// Discovery and topic reads must agree, including after a revision or a review.
const currentPreference = `m.state = 'active' AND r.kind = 'user-preference'
  AND (r.valid_from IS NULL OR julianday(r.valid_from) <= julianday('now'))
  AND (r.valid_to IS NULL OR julianday(r.valid_to) > julianday('now'))
  AND (r.expires_at IS NULL OR julianday(r.expires_at) > julianday('now'))
  AND (r.review_after IS NULL OR julianday(r.review_after) > julianday('now'))
  AND COALESCE(${latestContentSignal}, '') NOT IN ('incorrect','stale','contradicted')`;

const hasPreferenceRule = `json_type(r.content_json, '$.rule') = 'text'
  AND length(trim(json_extract(r.content_json, '$.rule'))) > 0
  AND json_type(r.content_json, '$.appliesTo') = 'array'`;

const joinedMemoryColumns = `
  m.id AS memory_record_id,
  m.space_id AS memory_space_id,
  m.logical_key AS memory_logical_key,
  m.state AS memory_state,
  m.created_at AS memory_created_at,
  m.updated_at AS memory_updated_at,
  m.current_revision_id AS memory_current_revision_id,
  m.index_status AS memory_index_status`;

const searchRevisionColumns = `
  r.id AS revision_id,
  r.revision_number,
  r.title,
  r.kind,
  r.salience,
  r.confidence,
  r.observed_at,
  r.valid_from,
  r.valid_to,
  r.expires_at,
  r.review_after,
  r.recorded_at,
  r.searchable_text`;

function now(): string {
  return new Date().toISOString();
}

function parseObject(value: unknown): JsonObject {
  if (typeof value !== 'string') return {};
  return z.record(z.string(), z.json()).parse(JSON.parse(value));
}

function optionalNumber(value: unknown): number | null {
  return typeof value === 'number' ? value : null;
}

function optionalString(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

function normalizeTags(tags: string[] | undefined): string[] {
  return [...new Set((tags ?? []).map((tag) => tag.trim().toLowerCase()).filter(Boolean))].sort();
}

function assertTemporalRange(validFrom: string | undefined, validTo: string | undefined): void {
  if (validFrom && validTo && validFrom >= validTo) {
    throw new Error('validFrom must be earlier than validTo');
  }
}

const listCursorSchema = compileSchema(z.object({ updatedAt: z.string(), id: z.string() }));
const feedbackCursorSchema = compileSchema(z.object({ createdAt: z.string(), id: z.string() }));
const spaceCursorSchema = compileSchema(
  z.object({
    rank: z.number().int().min(0),
    name: z.string(),
    id: z.string(),
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
  }),
);

function decodeListCursor(cursor: string): z.infer<typeof listCursorSchema> {
  try {
    return listCursorSchema.parse(JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')));
  } catch {
    throw new Error('Invalid memory list cursor');
  }
}

function encodeListCursor(updatedAt: string, id: string): string {
  return Buffer.from(JSON.stringify({ updatedAt, id }), 'utf8').toString('base64url');
}

function decodeSpaceCursor(cursor: string): z.infer<typeof spaceCursorSchema> {
  try {
    return spaceCursorSchema.parse(JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')));
  } catch {
    throw new Error('Invalid space list cursor');
  }
}

function encodeSpaceCursor(rank: number, name: string, id: string, fingerprint: string): string {
  return Buffer.from(JSON.stringify({ rank, name, id, fingerprint }), 'utf8').toString('base64url');
}

function spaceListFingerprint(filters: SpaceListFilters): string {
  return createHash('sha256')
    .update(
      stableStringify({
        id: filters.id ?? null,
        query: filters.query?.normalize('NFKC').trim().toLocaleLowerCase() || null,
        spaceIds: filters.spaceIds ? [...filters.spaceIds].sort() : null,
        state: filters.state ?? 'active',
      }),
      'utf8',
    )
    .digest('hex');
}

function escapeLike(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('%', '\\%').replaceAll('_', '\\_');
}

function ftsPrefixQuery(value: string): string | null {
  const terms = [...new Set(value.match(/[\p{L}\p{N}_]+/gu) ?? [])];
  if (terms.length === 0) return null;
  return terms.map((term) => `"${term.replaceAll('"', '""')}"*`).join(' AND ');
}

function normalizeLogicalKey(logicalKey: string | undefined): string | null {
  const normalized = logicalKey?.normalize('NFKC').trim();
  return normalized ? normalized : null;
}

function decodeFeedbackCursor(cursor: string): z.infer<typeof feedbackCursorSchema> {
  try {
    return feedbackCursorSchema.parse(
      JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')),
    );
  } catch {
    throw new Error('Invalid memory feedback cursor');
  }
}

function encodeFeedbackCursor(createdAt: string, id: string): string {
  return Buffer.from(JSON.stringify({ createdAt, id }), 'utf8').toString('base64url');
}

function emptyFeedbackSummary(revisionId: string): FeedbackSummary {
  return {
    revisionId,
    feedbackStatus: 'unreviewed',
    latestSignal: null,
    latestActorType: null,
    latestAt: null,
    reiterationCount: 0,
    contentEventCount: 0,
    retrievalEventCount: 0,
  };
}

function feedbackStatusForSignal(signal: ContentFeedbackSignal): FeedbackStatus {
  if (signal === 'verified') return 'verified';
  if (signal === 'correct') return 'supported';
  return 'needs-review';
}

// Only user-authored revision fields may carry forward. Never copy identity,
// actor, feedback, or derived projections from a previous revision.
function resolveRevision(previous: MemoryRevision, request: MemoryReviseInput): MemoryInput {
  const { mode, ...input } = request;
  if (mode === 'replace') return input;
  const omitted: string[] = [];
  for (const key of [
    'title',
    'kind',
    'tags',
    'metadata',
    'sources',
    'salience',
    'confidence',
    'observedAt',
    'validFrom',
    'validTo',
    'expiresAt',
    'reviewAfter',
  ] as const) {
    const value = previous[key];
    if (input[key] !== undefined || value === null) continue;
    if (
      Array.isArray(value)
        ? value.length === 0
        : typeof value === 'object' && Object.keys(value).length === 0
    )
      continue;
    if (mode === 'preserve') Object.assign(input, { [key]: value });
    else omitted.push(key);
  }
  if (omitted.length) {
    throw new Error(
      `Omitted fields: ${omitted.join(', ')}. Set mode to "preserve" to keep them or "replace" to clear them.`,
    );
  }
  return input;
}

function canonicalRevisionPayload(
  input: MemoryInput,
  tags: string[],
  metadata: JsonObject,
): JsonObject {
  return {
    confidence: input.confidence ?? null,
    content: input.content,
    expiresAt: input.expiresAt ?? null,
    kind: input.kind ?? null,
    metadata,
    observedAt: input.observedAt ?? null,
    reviewAfter: input.reviewAfter ?? null,
    salience: input.salience ?? null,
    sources: (input.sources ?? []).map((source) => ({
      label: source.label ?? null,
      metadata: source.metadata ?? {},
      observedAt: source.observedAt ?? null,
      type: source.type ?? null,
      uri: source.uri ?? null,
    })),
    tags,
    title: input.title ?? null,
    validFrom: input.validFrom ?? null,
    validTo: input.validTo ?? null,
  };
}

export class MemoryStore {
  private readonly database: DatabaseSync;
  private readonly migrations: MigrationStatus;
  private readonly ensuredModelProfileIds = new Set<string>();
  private readonly statements = new Map<string, StatementSync>();
  public readonly vectorAvailable: boolean;

  public constructor(
    private readonly config: AppConfig,
    private readonly logger: Logger,
    private readonly claimOwner: string | null = null,
  ) {
    mkdirSync(path.dirname(config.databasePath), { recursive: true });
    this.database = openDatabase(config.databasePath);
    if (!this.database.prepare("SELECT 1 FROM pragma_module_list WHERE name = 'fts5'").get()) {
      this.database.close();
      throw new Error(
        'Simple Memory requires a Node.js build with SQLite FTS5 (Node 22.16+ or 24+).',
      );
    }
    this.database.exec('PRAGMA journal_mode = WAL');
    this.database.exec('PRAGMA foreign_keys = ON');
    this.database.exec('PRAGMA temp_store = MEMORY');
    this.database.exec('PRAGMA cache_size = -16000');
    let vectorExtensionLoaded = false;
    try {
      loadVectorExtension(this.database);
      vectorExtensionLoaded = true;
    } catch (error) {
      this.logger.warn('sqlite-vec unavailable; semantic search will degrade', {
        error: String(error),
      });
    }
    this.migrations = applyMigrations(this.database, config.databasePath, this.logger);
    this.recoverExpiredIndexJobs();
    this.ensureDefaultSpace();
    let vectorAvailable = false;
    if (vectorExtensionLoaded) {
      const initializedCurrentVectors = this.ensureVectorTables();
      if (initializedCurrentVectors) {
        this.logger.info('Initialized current-revision vector index');
      }
      vectorAvailable = true;
    }
    this.vectorAvailable = vectorAvailable;
    // Older releases completed timed-out jobs. Only revive the latest ordinary
    // job of each current lexical revision, never an old or superseded attempt.
    if (this.canRetryEmbeddings && this.acceptsEmbeddingProfile()) {
      this.retryLexicalIndexJobs();
    }
    this.database.exec('PRAGMA optimize = 0x10002');
  }

  private ensureVectorTables(): boolean {
    this.database.exec(
      `CREATE VIRTUAL TABLE IF NOT EXISTS memory_vectors USING vec0(
        segment_id TEXT PRIMARY KEY,
        embedding float[${this.config.embeddingDimension}],
        model_profile_id TEXT PARTITION KEY
      )`,
    );
    let initializedCurrentVectors = false;
    transaction(this.database, () => {
      const currentVectorTableExists =
        this.database
          .prepare(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_current_vectors'",
          )
          .get() !== undefined;
      this.database.exec(
        `CREATE VIRTUAL TABLE IF NOT EXISTS memory_current_vectors USING vec0(
            segment_id TEXT PRIMARY KEY,
            embedding float[${this.config.embeddingDimension}],
            model_profile_id TEXT PARTITION KEY,
            memory_id TEXT,
            space_id TEXT,
            memory_state TEXT,
            space_state TEXT,
            kind TEXT,
            confidence FLOAT,
            salience FLOAT,
            valid_from TEXT,
            valid_to TEXT,
            expires_at TEXT,
            recorded_at TEXT
          )`,
      );
      if (!currentVectorTableExists) {
        this.database.exec(
          `INSERT INTO memory_current_vectors(
             segment_id, embedding, model_profile_id, memory_id, space_id,
             memory_state, space_state, kind, confidence, salience,
             valid_from, valid_to, expires_at, recorded_at
           )
           SELECT vector.segment_id,
                  vector.embedding,
                  vector.model_profile_id,
                  memory.id,
                  memory.space_id,
                  memory.state,
                  CASE WHEN space.deleted_at IS NULL THEN 'active' ELSE 'deleted' END,
                  COALESCE(revision.kind, ''),
                  CAST(COALESCE(revision.confidence, -1) AS REAL),
                  CAST(COALESCE(revision.salience, -1) AS REAL),
                  COALESCE(revision.valid_from, ''),
                  COALESCE(revision.valid_to, '${VECTOR_UNBOUNDED_FUTURE}'),
                  COALESCE(revision.expires_at, '${VECTOR_UNBOUNDED_FUTURE}'),
                  revision.recorded_at
           FROM memory_vectors vector
           JOIN memory_segments segment ON segment.id = vector.segment_id
           JOIN memories memory ON memory.id = segment.memory_id
           JOIN memory_revisions revision ON revision.id = segment.revision_id
           JOIN spaces space ON space.id = memory.space_id
           WHERE memory.current_revision_id = segment.revision_id`,
        );
        initializedCurrentVectors = true;
      }
    });
    return initializedCurrentVectors;
  }

  private ensureDefaultSpace(): void {
    this.database
      .prepare(
        `INSERT INTO spaces(id, name, description, metadata_json, created_at)
         VALUES ('default', 'Global', 'Broadly applicable preferences, working norms, and durable context shared across projects and domains. Context-specific information belongs in its own space.', '{}', ?)
         ON CONFLICT(id) DO UPDATE SET
           name = excluded.name,
           description = excluded.description`,
      )
      .run(now());
  }

  private prepare(sql: string): StatementSync {
    let statement = this.statements.get(sql);
    if (!statement) {
      if (this.statements.size >= MAX_CACHED_STATEMENTS) this.statements.clear();
      statement = this.database.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }

  private allRows(sql: string, ...parameters: SQLInputValue[]): Row[] {
    return this.prepare(sql).all(...parameters);
  }

  private getRow(
    sql: string,
    ...parameters: SQLInputValue[]
  ): Record<string, SQLOutputValue> | undefined {
    return this.prepare(sql).get(...parameters);
  }

  private requireRow(sql: string, ...parameters: SQLInputValue[]): Record<string, SQLOutputValue> {
    const row = this.getRow(sql, ...parameters);
    if (!row) throw new Error('Database invariant failed: expected a row');
    return row;
  }

  public createSpace(input: {
    id?: string;
    name: string;
    description?: string;
    metadata?: JsonObject;
  }): Row {
    const id = input.id?.trim() || randomUUID();
    const existing = this.getRow('SELECT deleted_at FROM spaces WHERE id = ?', id);
    if (existing) {
      if (existing.deleted_at !== null) {
        throw new Error(`Memory space ${id} is deleted; restore it instead of recreating it`);
      }
      throw new Error(`Memory space already exists: ${id}`);
    }
    const createdAt = now();
    this.database
      .prepare(
        `INSERT INTO spaces(id, name, description, metadata_json, created_at)
         VALUES (?, ?, ?, ?, ?)`,
      )
      .run(
        id,
        input.name.trim(),
        input.description ?? null,
        stableStringify(input.metadata ?? {}),
        createdAt,
      );
    return {
      id,
      name: input.name.trim(),
      description: input.description ?? null,
      metadata: input.metadata ?? {},
      createdAt,
      deletedAt: null,
    };
  }

  private spaceFromRow(row: Row, includeMetadata = true): SpaceRecord {
    return {
      id: String(row.id),
      name: String(row.name),
      description: optionalString(row.description),
      metadata: includeMetadata ? parseObject(row.metadata_json) : {},
      createdAt: String(row.created_at),
      deletedAt: optionalString(row.deleted_at),
    };
  }

  public listSpaces(filters: SpaceListFilters = {}): SpaceListPage {
    const clauses: string[] = [];
    const parameters: SQLInputValue[] = [];
    if (filters.spaceIds !== undefined) {
      if (filters.spaceIds.length === 0) clauses.push('0 = 1');
      else {
        clauses.push(`id IN (${filters.spaceIds.map(() => '?').join(',')})`);
        parameters.push(...filters.spaceIds);
      }
    }
    if (filters.id) {
      clauses.push('id = ?');
      parameters.push(filters.id);
    }
    const state: SpaceState = filters.state ?? 'active';
    clauses.push(state === 'active' ? 'deleted_at IS NULL' : 'deleted_at IS NOT NULL');

    const normalizedQuery = filters.query?.normalize('NFKC').trim().toLocaleLowerCase() || null;
    const rankParameters: SQLInputValue[] = [];
    let rankSql = '0';
    if (normalizedQuery) {
      const escaped = escapeLike(normalizedQuery);
      const prefix = `${escaped}%`;
      const ftsQuery = ftsPrefixQuery(normalizedQuery);
      rankSql = `CASE
        WHEN id = ? COLLATE NOCASE THEN 0
        WHEN name = ? COLLATE NOCASE THEN 1
        WHEN id COLLATE NOCASE LIKE ? ESCAPE '\\' THEN 2
        WHEN name COLLATE NOCASE LIKE ? ESCAPE '\\' THEN 3
        ELSE 4
      END`;
      rankParameters.push(normalizedQuery, normalizedQuery, prefix, prefix);
      clauses.push(`(
        id = ? COLLATE NOCASE
        OR name = ? COLLATE NOCASE
        OR id COLLATE NOCASE LIKE ? ESCAPE '\\'
        OR name COLLATE NOCASE LIKE ? ESCAPE '\\'
        ${ftsQuery ? 'OR id IN (SELECT space_id FROM space_fts WHERE space_fts MATCH ?)' : ''}
      )`);
      parameters.push(
        normalizedQuery,
        normalizedQuery,
        prefix,
        prefix,
        ...(ftsQuery ? [ftsQuery] : []),
      );
    }

    const fingerprint = spaceListFingerprint(filters);
    const outerClauses: string[] = [];
    const outerParameters: SQLInputValue[] = [];
    if (filters.cursor) {
      const cursor = decodeSpaceCursor(filters.cursor);
      if (cursor.fingerprint !== fingerprint) {
        throw new Error('Space list cursor does not match the current filters');
      }
      outerClauses.push(`(
        match_rank > ?
        OR (match_rank = ? AND normalized_name > ?)
        OR (match_rank = ? AND normalized_name = ? AND id > ?)
      )`);
      outerParameters.push(
        cursor.rank,
        cursor.rank,
        cursor.name,
        cursor.rank,
        cursor.name,
        cursor.id,
      );
    }
    const limit = Math.min(filters.limit ?? 20, 100);
    const rows = this.allRows(
      `SELECT * FROM (
         SELECT spaces.*, lower(name) AS normalized_name, ${rankSql} AS match_rank
         FROM spaces
         WHERE ${clauses.join(' AND ')}
       ) ranked
       ${outerClauses.length > 0 ? `WHERE ${outerClauses.join(' AND ')}` : ''}
       ORDER BY match_rank, normalized_name, id
       LIMIT ?`,
      ...rankParameters,
      ...parameters,
      ...outerParameters,
      limit + 1,
    );
    const hasMore = rows.length > limit;
    const pageRows = rows.slice(0, limit);
    const last = pageRows.at(-1);
    return {
      items: pageRows.map((row) => this.spaceFromRow(row, filters.includeMetadata ?? false)),
      nextCursor:
        hasMore && last
          ? encodeSpaceCursor(
              Number(last.match_rank),
              String(last.normalized_name),
              String(last.id),
              fingerprint,
            )
          : null,
    };
  }

  public spaceState(spaceId: string): SpaceState | null {
    const row = this.getRow('SELECT deleted_at FROM spaces WHERE id = ?', spaceId);
    if (!row) return null;
    return row.deleted_at === null ? 'active' : 'deleted';
  }

  public deleteSpace(spaceId: string): SpaceRecord {
    if (spaceId === 'default') throw new Error('The default memory space cannot be deleted');
    const existing = this.getRow('SELECT * FROM spaces WHERE id = ?', spaceId);
    if (!existing) throw new Error(`Memory space not found: ${spaceId}`);
    if (existing.deleted_at !== null) return this.spaceFromRow(existing);
    transaction(this.database, () => {
      this.database
        .prepare('UPDATE spaces SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL')
        .run(now(), spaceId);
      this.updateCurrentVectorState('space', spaceId);
    });
    return this.spaceFromRow(this.requireRow('SELECT * FROM spaces WHERE id = ?', spaceId));
  }

  public restoreSpace(spaceId: string): SpaceRecord {
    const existing = this.getRow('SELECT * FROM spaces WHERE id = ?', spaceId);
    if (!existing) throw new Error(`Memory space not found: ${spaceId}`);
    if (existing.deleted_at === null) return this.spaceFromRow(existing);
    transaction(this.database, () => {
      this.database
        .prepare('UPDATE spaces SET deleted_at = NULL WHERE id = ? AND deleted_at IS NOT NULL')
        .run(spaceId);
      this.updateCurrentVectorState('space', spaceId);
    });
    return this.spaceFromRow(this.requireRow('SELECT * FROM spaces WHERE id = ?', spaceId));
  }

  // Read both visibility fields inside the caller's transaction. Keyed vec0
  // updates leave historical vectors intact and ignore not-yet-indexed segments.
  private updateCurrentVectorState(scope: 'memory' | 'space', id: string): void {
    if (!this.vectorAvailable) return;
    const filter = scope === 'memory' ? 'm.id' : 'm.space_id';
    const segments = this.prepare(
      `SELECT s.id, m.state, p.deleted_at FROM memories m
       JOIN spaces p ON p.id = m.space_id
       JOIN memory_segments s ON s.revision_id = m.current_revision_id
       WHERE ${filter} = ?`,
    );
    const update = this.prepare(
      'UPDATE memory_current_vectors SET memory_state = ?, space_state = ? WHERE segment_id = ?',
    );
    for (const segment of segments.iterate(id)) {
      update.run(
        String(segment.state),
        segment.deleted_at === null ? 'active' : 'deleted',
        String(segment.id),
      );
    }
  }

  private assertSpace(spaceId: string): void {
    if (
      !this.database
        .prepare('SELECT 1 FROM spaces WHERE id = ? AND deleted_at IS NULL')
        .get(spaceId)
    ) {
      throw new Error(`Memory space not found or deleted: ${spaceId}`);
    }
  }

  public ensureModelProfile(input: {
    provider: string;
    model: string;
    modelRevision: string;
    dimensions: number;
    instructionHash: string;
  }): string {
    const id = embeddingProfileId(input);
    if (this.ensuredModelProfileIds.has(id)) return id;
    this.database
      .prepare(
        `INSERT OR IGNORE INTO model_profiles(
          id, provider, model, model_revision, dimensions, instruction_hash, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        id,
        input.provider,
        input.model,
        input.modelRevision,
        input.dimensions,
        input.instructionHash,
        now(),
      );
    this.ensuredModelProfileIds.add(id);
    return id;
  }

  public createMemory(input: MemoryCreateInput, actor: string | null = null): MemoryRecord {
    const spaceId = input.spaceId ?? 'default';
    this.assertSpace(spaceId);
    assertTemporalRange(input.validFrom, input.validTo);
    const logicalKey = normalizeLogicalKey(input.logicalKey);
    const memoryId = randomUUID();
    const revisionId = randomUUID();
    const timestamp = now();
    const tags = normalizeTags(input.tags);
    const metadata = input.metadata ?? {};
    const searchableText = searchableProjection({
      title: input.title ?? null,
      kind: input.kind ?? null,
      content: input.content,
      tags,
      metadata,
      sources: input.sources ?? [],
    });
    const createdId = transaction(this.database, (): string => {
      if (input.idempotencyKey) {
        const existing = this.getRow(
          'SELECT id FROM memories WHERE space_id = ? AND idempotency_key = ?',
          spaceId,
          input.idempotencyKey,
        );
        if (existing) return String(existing.id);
      }
      validatePreference(input);
      if (logicalKey) {
        const existing = this.getRow(
          'SELECT * FROM memories WHERE space_id = ? AND logical_key = ?',
          spaceId,
          logicalKey,
        );
        if (existing) throw this.identityConflict(existing, logicalKey);
      }
      this.database
        .prepare(
          `INSERT INTO memories(
            id, space_id, state, current_revision_id, created_at, updated_at, index_status,
            idempotency_key, logical_key
          ) VALUES (?, ?, 'active', ?, ?, ?, 'pending', ?, ?)`,
        )
        .run(
          memoryId,
          spaceId,
          revisionId,
          timestamp,
          timestamp,
          input.idempotencyKey ?? null,
          logicalKey,
        );
      this.database
        .prepare(
          `INSERT INTO memory_state_events(id, memory_id, event_number, state, recorded_at)
           VALUES (?, ?, 1, 'active', ?)`,
        )
        .run(randomUUID(), memoryId, timestamp);
      this.insertRevision({
        id: revisionId,
        memoryId,
        revisionNumber: 1,
        parentRevisionId: null,
        input,
        tags,
        metadata,
        actor,
        recordedAt: timestamp,
        searchableText,
      });
      this.createIndexJob(revisionId, timestamp);
      return memoryId;
    });
    return this.getMemory(createdId);
  }

  public memorySpaceId(memoryId: string): string | null {
    const row = this.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    return row ? String(row.space_id) : null;
  }

  public linkSpaceIds(linkId: string): { fromSpaceId: string; toSpaceId: string } | null {
    const row = this.getRow(
      'SELECT from_space_id, to_space_id FROM memory_links WHERE id = ?',
      linkId,
    );
    return row
      ? { fromSpaceId: String(row.from_space_id), toSpaceId: String(row.to_space_id) }
      : null;
  }

  public reviseMemory(
    memoryId: string,
    request: MemoryReviseInput,
    expectedRevisionId: string,
    actor: string | null = null,
  ): MemoryRecord {
    const current = this.getMemory(memoryId);
    if (current.canonicalMemoryId) {
      throw new Error(
        `Merged memories cannot be revised; revise canonical memory ${current.canonicalMemoryId}`,
      );
    }
    if (current.state === 'deleted') throw new Error('Deleted memories cannot be revised');
    if (request.spaceId && request.spaceId !== current.spaceId) {
      throw new Error('A memory revision cannot move between spaces');
    }
    if (current.currentRevisionId !== expectedRevisionId) {
      throw new Error(
        `Revision conflict: expected ${expectedRevisionId}, current is ${current.currentRevisionId}`,
      );
    }
    const input = resolveRevision(current.revision, request);
    validatePreference(input, current.revision);
    assertTemporalRange(input.validFrom, input.validTo);
    const revisionId = randomUUID();
    const timestamp = now();
    const tags = normalizeTags(input.tags);
    const metadata = input.metadata ?? {};
    const searchableText = searchableProjection({
      title: input.title ?? null,
      kind: input.kind ?? null,
      content: input.content,
      tags,
      metadata,
      sources: input.sources ?? [],
    });
    transaction(this.database, () => {
      const changed = this.database
        .prepare(
          `UPDATE memories SET current_revision_id = ?, updated_at = ?, index_status = 'pending'
           WHERE id = ? AND current_revision_id = ?
             AND NOT EXISTS (
               SELECT 1 FROM memory_redirect_events redirect
               WHERE redirect.source_memory_id = memories.id
             )`,
        )
        .run(revisionId, timestamp, memoryId, expectedRevisionId);
      if (changed.changes !== 1) {
        const canonicalMemoryId = this.redirectTarget(memoryId);
        if (canonicalMemoryId) {
          throw new Error(
            `Merged memories cannot be revised; revise canonical memory ${canonicalMemoryId}`,
          );
        }
        throw new Error('Revision conflict during update');
      }
      // Retire the old head atomically. Historical vectors remain searchable by time.
      if (this.vectorAvailable) {
        const remove = this.prepare('DELETE FROM memory_current_vectors WHERE segment_id = ?');
        for (const row of this.allRows(
          'SELECT id FROM memory_segments WHERE revision_id = ?',
          expectedRevisionId,
        ))
          remove.run(String(row.id));
      }
      this.insertRevision({
        id: revisionId,
        memoryId,
        revisionNumber: current.revision.revisionNumber + 1,
        parentRevisionId: expectedRevisionId,
        input,
        tags,
        metadata,
        actor,
        recordedAt: timestamp,
        searchableText,
      });
      this.createIndexJob(revisionId, timestamp);
    });
    return this.getMemory(memoryId);
  }

  private insertRevision(args: {
    id: string;
    memoryId: string;
    revisionNumber: number;
    parentRevisionId: string | null;
    input: MemoryInput;
    tags: string[];
    metadata: JsonObject;
    actor: string | null;
    recordedAt: string;
    searchableText: string;
  }): void {
    const { input } = args;
    this.database
      .prepare(
        `INSERT INTO memory_revisions(
          id, memory_id, revision_number, parent_revision_id, title, kind, content_json,
          metadata_json, salience, confidence, observed_at, valid_from, valid_to, expires_at,
          review_after, recorded_at, actor, content_hash, searchable_text
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        args.id,
        args.memoryId,
        args.revisionNumber,
        args.parentRevisionId,
        input.title ?? null,
        input.kind ?? null,
        stableStringify(input.content),
        stableStringify(args.metadata),
        input.salience ?? null,
        input.confidence ?? null,
        input.observedAt ?? null,
        input.validFrom ?? null,
        input.validTo ?? null,
        input.expiresAt ?? null,
        input.reviewAfter ?? null,
        args.recordedAt,
        args.actor,
        contentHash(canonicalRevisionPayload(input, args.tags, args.metadata)),
        args.searchableText,
      );
    const insertTag = this.prepare('INSERT INTO revision_tags(revision_id, tag) VALUES (?, ?)');
    for (const tag of args.tags) insertTag.run(args.id, tag);
    const insertSource = this.prepare(
      `INSERT INTO revision_sources(
        id, revision_id, uri, label, type, observed_at, metadata_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    );
    for (const source of input.sources ?? []) {
      insertSource.run(
        randomUUID(),
        args.id,
        source.uri ?? null,
        source.label ?? null,
        source.type ?? null,
        source.observedAt ?? null,
        stableStringify(source.metadata ?? {}),
      );
    }
  }

  private createIndexJob(revisionId: string, timestamp: string): void {
    this.database
      .prepare(
        `INSERT INTO index_jobs(id, revision_id, status, attempts, created_at, updated_at)
         VALUES (?, ?, 'pending', 0, ?, ?)`,
      )
      .run(randomUUID(), revisionId, timestamp, timestamp);
  }

  private sourceFromRow(row: Row): SourceInput {
    const result: SourceInput = { metadata: parseObject(row.metadata_json) };
    if (typeof row.uri === 'string') result.uri = row.uri;
    if (typeof row.label === 'string') result.label = row.label;
    if (typeof row.type === 'string') result.type = row.type;
    if (typeof row.observed_at === 'string') result.observedAt = row.observed_at;
    return result;
  }

  private redirectTarget(memoryId: string, atTime?: string): string | null {
    const row = this.getRow(
      `SELECT canonical_memory_id FROM memory_redirect_events
       WHERE source_memory_id = ? ${atTime ? 'AND created_at <= ?' : ''}
       ORDER BY created_at DESC, id DESC LIMIT 1`,
      memoryId,
      ...(atTime ? [atTime] : []),
    );
    return row ? String(row.canonical_memory_id) : null;
  }

  private resolveCanonicalMemoryId(memoryId: string, atTime?: string): string {
    const visited = new Set<string>();
    let current = memoryId;
    while (true) {
      if (visited.has(current)) throw new Error('Memory redirect cycle detected');
      visited.add(current);
      const target = this.redirectTarget(current, atTime);
      if (!target) return current;
      current = target;
    }
  }

  private identityConflict(memory: Row, logicalKey: string): MemoryIdentityConflictError {
    const matchedMemoryId = String(memory.id);
    const canonicalMemoryId = this.resolveCanonicalMemoryId(matchedMemoryId);
    const canonical = this.requireRow('SELECT * FROM memories WHERE id = ?', canonicalMemoryId);
    return new MemoryIdentityConflictError({
      spaceId: String(memory.space_id),
      logicalKey,
      matchedMemoryId,
      canonicalMemoryId,
      currentRevisionId: String(canonical.current_revision_id),
      state: memoryStateSchema.parse(canonical.state),
    });
  }

  private loadRevisionRelations(
    revisionIds: string[],
    includeSourceMetadata = true,
  ): RevisionRelations {
    const uniqueIds = [...new Set(revisionIds)];
    const tagsByRevisionId = new Map<string, string[]>();
    const sourcesByRevisionId = new Map<string, SourceInput[]>();
    if (uniqueIds.length === 0) return { sourcesByRevisionId, tagsByRevisionId };

    for (let offset = 0; offset < uniqueIds.length; offset += 500) {
      const batch = uniqueIds.slice(offset, offset + 500);
      const placeholders = batch.map(() => '?').join(',');
      for (const row of this.allRows(
        `SELECT revision_id, tag FROM revision_tags
         WHERE revision_id IN (${placeholders}) ORDER BY revision_id, tag`,
        ...batch,
      )) {
        const revisionId = String(row.revision_id);
        const tags = tagsByRevisionId.get(revisionId) ?? [];
        tags.push(String(row.tag));
        tagsByRevisionId.set(revisionId, tags);
      }
      const sourceColumns = includeSourceMetadata
        ? '*'
        : `id, revision_id, uri, label, type, observed_at, '{}' AS metadata_json`;
      for (const row of this.allRows(
        `SELECT ${sourceColumns} FROM revision_sources
         WHERE revision_id IN (${placeholders}) ORDER BY revision_id, id`,
        ...batch,
      )) {
        const revisionId = String(row.revision_id);
        const sources = sourcesByRevisionId.get(revisionId) ?? [];
        sources.push(this.sourceFromRow(row));
        sourcesByRevisionId.set(revisionId, sources);
      }
    }
    return { sourcesByRevisionId, tagsByRevisionId };
  }

  private loadRevisionTags(revisionIds: string[]): Map<string, string[]> {
    const uniqueIds = [...new Set(revisionIds)];
    const tagsByRevisionId = new Map<string, string[]>();
    for (let offset = 0; offset < uniqueIds.length; offset += 500) {
      const batch = uniqueIds.slice(offset, offset + 500);
      if (batch.length === 0) continue;
      const placeholders = batch.map(() => '?').join(',');
      for (const row of this.allRows(
        `SELECT revision_id, tag FROM revision_tags
         WHERE revision_id IN (${placeholders}) ORDER BY revision_id, tag`,
        ...batch,
      )) {
        const revisionId = String(row.revision_id);
        const tags = tagsByRevisionId.get(revisionId) ?? [];
        tags.push(String(row.tag));
        tagsByRevisionId.set(revisionId, tags);
      }
    }
    return tagsByRevisionId;
  }

  private feedbackFromRow(row: Row): MemoryFeedback {
    const actorType = optionalString(row.actor_type);
    return {
      id: String(row.id),
      memoryId: String(row.memory_id),
      revisionId: optionalString(row.revision_id),
      scope: storedFeedbackScopeSchema.parse(row.scope),
      signal: String(row.signal),
      actorType: actorType === null ? null : feedbackActorTypeSchema.parse(actorType),
      actorId: optionalString(row.actor_id),
      query: optionalString(row.query),
      value: optionalNumber(row.value),
      note: optionalString(row.note),
      metadata: parseObject(row.metadata_json),
      createdAt: String(row.created_at),
    };
  }

  private loadFeedbackSummaries(
    revisionIds: string[],
    atTime?: string,
  ): Map<string, FeedbackSummary> {
    const uniqueIds = [...new Set(revisionIds)];
    const summaries = new Map<string, FeedbackSummary>();
    for (const revisionId of uniqueIds) summaries.set(revisionId, emptyFeedbackSummary(revisionId));
    for (let offset = 0; offset < uniqueIds.length; offset += 500) {
      const batch = uniqueIds.slice(offset, offset + 500);
      if (batch.length === 0) continue;
      const placeholders = batch.map(() => '?').join(',');
      const temporalClause = atTime ? 'AND created_at <= ?' : '';
      const rows = this.allRows(
        `WITH standardized AS (
           SELECT revision_id, scope, signal, actor_type, created_at, id,
                  COUNT(*) OVER (PARTITION BY revision_id, scope) AS event_count,
                  COUNT(*) FILTER (
                    WHERE scope = 'content' AND actor_type = 'user' AND signal = 'correct'
                      AND json_type(metadata_json, '$.reiterated') = 'true'
                  ) OVER (PARTITION BY revision_id, scope) AS reiteration_count,
                  ROW_NUMBER() OVER (
                    PARTITION BY revision_id, scope ORDER BY created_at DESC, id DESC
                  ) AS event_rank
             FROM memory_feedback
            WHERE revision_id IN (${placeholders})
              ${temporalClause}
              AND (
                (scope = 'content' AND signal IN ('verified', 'correct', 'incorrect', 'stale', 'contradicted'))
                OR
                (scope = 'retrieval' AND signal IN ('relevant', 'irrelevant', 'helpful', 'not_helpful'))
              )
         )
         SELECT revision_id, scope, signal, actor_type, created_at, event_count, reiteration_count
           FROM standardized WHERE event_rank = 1`,
        ...batch,
        ...(atTime ? [atTime] : []),
      );
      for (const row of rows) {
        const revisionId = String(row.revision_id);
        const summary = summaries.get(revisionId) ?? emptyFeedbackSummary(revisionId);
        if (row.scope === 'content') {
          const signal = contentFeedbackSignalSchema.parse(row.signal);
          const actorType = optionalString(row.actor_type);
          summary.feedbackStatus = feedbackStatusForSignal(signal);
          summary.latestSignal = signal;
          summary.latestActorType =
            actorType === null ? null : feedbackActorTypeSchema.parse(actorType);
          summary.latestAt = String(row.created_at);
          summary.contentEventCount = Number(row.event_count);
          summary.reiterationCount = Number(row.reiteration_count);
        } else if (row.scope === 'retrieval') {
          summary.retrievalEventCount = Number(row.event_count);
        }
        summaries.set(revisionId, summary);
      }
    }
    return summaries;
  }

  private revisionFromRow(row: Row, relations?: RevisionRelations): MemoryRevision {
    const revisionId = String(row.revision_id ?? row.id);
    const tags = relations
      ? (relations.tagsByRevisionId.get(revisionId) ?? [])
      : this.allRows(
          'SELECT tag FROM revision_tags WHERE revision_id = ? ORDER BY tag',
          revisionId,
        ).map((tag) => String(tag.tag));
    const sources = relations
      ? (relations.sourcesByRevisionId.get(revisionId) ?? [])
      : this.allRows(
          'SELECT * FROM revision_sources WHERE revision_id = ? ORDER BY id',
          revisionId,
        ).map((source) => this.sourceFromRow(source));
    return {
      id: revisionId,
      memoryId: String(row.memory_id),
      revisionNumber: Number(row.revision_number),
      parentRevisionId: optionalString(row.parent_revision_id),
      title: optionalString(row.title),
      kind: optionalString(row.kind),
      content: parseJsonValue(String(row.content_json)),
      tags,
      metadata: parseObject(row.metadata_json),
      sources,
      salience: optionalNumber(row.salience),
      confidence: optionalNumber(row.confidence),
      observedAt: optionalString(row.observed_at),
      validFrom: optionalString(row.valid_from),
      validTo: optionalString(row.valid_to),
      expiresAt: optionalString(row.expires_at),
      reviewAfter: optionalString(row.review_after),
      recordedAt: String(row.recorded_at),
      actor: optionalString(row.actor),
      contentHash: String(row.content_hash),
      searchableText: String(row.searchable_text),
    };
  }

  private historyRevisionFromRow(
    row: Row,
    relations: RevisionRelations,
    includeContent: boolean,
  ): MemoryHistoryRevision {
    const revisionId = String(row.revision_id ?? row.id);
    const revision: MemoryHistoryRevision = {
      id: revisionId,
      revisionNumber: Number(row.revision_number),
      parentRevisionId: optionalString(row.parent_revision_id),
      title: optionalString(row.title),
      kind: optionalString(row.kind),
      tags: relations.tagsByRevisionId.get(revisionId) ?? [],
      sources: relations.sourcesByRevisionId.get(revisionId) ?? [],
      salience: optionalNumber(row.salience),
      confidence: optionalNumber(row.confidence),
      observedAt: optionalString(row.observed_at),
      validFrom: optionalString(row.valid_from),
      validTo: optionalString(row.valid_to),
      expiresAt: optionalString(row.expires_at),
      reviewAfter: optionalString(row.review_after),
      recordedAt: String(row.recorded_at),
      actor: optionalString(row.actor),
    };
    if (includeContent) {
      revision.content = parseJsonValue(String(row.content_json));
      revision.metadata = parseObject(row.metadata_json);
    }
    return revision;
  }

  private searchRevisionFromRow(row: Row, relations: RevisionRelations): MemorySearchRevision {
    const revisionId = String(row.revision_id);
    return {
      id: revisionId,
      revisionNumber: Number(row.revision_number),
      title: optionalString(row.title),
      kind: optionalString(row.kind),
      tags: relations.tagsByRevisionId.get(revisionId) ?? [],
      sources: relations.sourcesByRevisionId.get(revisionId) ?? [],
      salience: optionalNumber(row.salience),
      confidence: optionalNumber(row.confidence),
      observedAt: optionalString(row.observed_at),
      validFrom: optionalString(row.valid_from),
      validTo: optionalString(row.valid_to),
      expiresAt: optionalString(row.expires_at),
      reviewAfter: optionalString(row.review_after),
      recordedAt: String(row.recorded_at),
      searchableText: String(row.searchable_text),
    };
  }

  private loadIdentityInfo(memories: Row[], atTime?: string): Map<string, MemoryIdentityInfo> {
    const memoryIds = memories.map((memory) => String(memory.memory_record_id ?? memory.id));
    const identities = new Map<string, MemoryIdentityInfo>();
    for (const memory of memories) {
      const memoryId = String(memory.memory_record_id ?? memory.id);
      identities.set(memoryId, {
        logicalKey: optionalString(memory.memory_logical_key ?? memory.logical_key),
        canonicalMemoryId: null,
        mergedMemoryCount: 0,
      });
    }
    if (memoryIds.length === 0) return identities;

    const placeholders = memoryIds.map(() => '?').join(',');
    const temporalClause = atTime ? 'AND redirect.created_at <= ?' : '';
    const newerTemporalClause = atTime ? 'AND newer.created_at <= ?' : '';
    const latestClause = `NOT EXISTS (
      SELECT 1 FROM memory_redirect_events newer
      WHERE newer.source_memory_id = redirect.source_memory_id
        ${newerTemporalClause}
        AND (
          newer.created_at > redirect.created_at
          OR (newer.created_at = redirect.created_at AND newer.id > redirect.id)
        )
    )`;
    const parametersForTime = atTime ? [atTime, atTime] : [];
    const rows = this.allRows(
      `SELECT redirect.source_memory_id, redirect.canonical_memory_id
       FROM memory_redirect_events redirect
       WHERE (
         redirect.source_memory_id IN (${placeholders})
         OR redirect.canonical_memory_id IN (${placeholders})
       )
       ${temporalClause}
       AND ${latestClause}
       ORDER BY redirect.created_at, redirect.id`,
      ...memoryIds,
      ...memoryIds,
      ...parametersForTime,
    );
    for (const row of rows) {
      const sourceMemoryId = String(row.source_memory_id);
      const canonicalMemoryId = String(row.canonical_memory_id);
      const source = identities.get(sourceMemoryId);
      if (source) source.canonicalMemoryId = canonicalMemoryId;
      const canonical = identities.get(canonicalMemoryId);
      if (canonical) canonical.mergedMemoryCount += 1;
    }
    return identities;
  }

  private memoryFromRows(
    memory: Row,
    revision: Row,
    state = memoryStateSchema.parse(memory.state),
    atTime?: string,
  ): MemoryRecord {
    const revisionId = String(revision.revision_id ?? revision.id);
    const identity = this.loadIdentityInfo([memory], atTime).get(String(memory.id));
    return {
      id: String(memory.id),
      spaceId: String(memory.space_id),
      logicalKey: identity?.logicalKey ?? null,
      canonicalMemoryId: identity?.canonicalMemoryId ?? null,
      mergedMemoryCount: identity?.mergedMemoryCount ?? 0,
      state,
      createdAt: String(memory.created_at),
      updatedAt: String(memory.updated_at),
      currentRevisionId: String(memory.current_revision_id),
      indexStatus: memoryIndexStatusSchema.parse(memory.index_status),
      revision: this.revisionFromRow(revision),
      feedbackSummary:
        this.loadFeedbackSummaries([revisionId], atTime).get(revisionId) ??
        emptyFeedbackSummary(revisionId),
    };
  }

  private summaryMemoryFromJoinedRow(
    row: Row,
    tagsByRevisionId: Map<string, string[]>,
    feedbackSummaries: Map<string, FeedbackSummary>,
    identities: Map<string, MemoryIdentityInfo>,
  ): MemorySummaryRecord {
    const memoryId = String(row.memory_record_id);
    const revisionId = String(row.revision_id);
    const identity = identities.get(memoryId);
    return {
      id: memoryId,
      spaceId: String(row.memory_space_id),
      logicalKey: identity?.logicalKey ?? null,
      canonicalMemoryId: identity?.canonicalMemoryId ?? null,
      mergedMemoryCount: identity?.mergedMemoryCount ?? 0,
      state: memoryStateSchema.parse(row.memory_state),
      updatedAt: String(row.memory_updated_at),
      currentRevisionId: String(row.memory_current_revision_id),
      indexStatus: memoryIndexStatusSchema.parse(row.memory_index_status),
      revision: {
        id: revisionId,
        revisionNumber: Number(row.revision_number),
        title: optionalString(row.title),
        kind: optionalString(row.kind),
        tags: tagsByRevisionId.get(revisionId) ?? [],
        salience: optionalNumber(row.salience),
        confidence: optionalNumber(row.confidence),
        validFrom: optionalString(row.valid_from),
        validTo: optionalString(row.valid_to),
        expiresAt: optionalString(row.expires_at),
        reviewAfter: optionalString(row.review_after),
      },
      feedbackSummary: feedbackSummaries.get(revisionId) ?? emptyFeedbackSummary(revisionId),
    };
  }

  private searchMemoryFromJoinedRow(
    row: Row,
    relations: RevisionRelations,
    feedbackSummaries: Map<string, FeedbackSummary>,
    identities: Map<string, MemoryIdentityInfo>,
    state?: MemoryState,
  ): MemorySearchRecord {
    const memoryId = String(row.memory_record_id);
    const revisionId = String(row.revision_id);
    const identity = identities.get(memoryId);
    return {
      id: memoryId,
      spaceId: String(row.memory_space_id),
      logicalKey: identity?.logicalKey ?? null,
      canonicalMemoryId: identity?.canonicalMemoryId ?? null,
      mergedMemoryCount: identity?.mergedMemoryCount ?? 0,
      state: state ?? memoryStateSchema.parse(row.memory_state),
      updatedAt: String(row.memory_updated_at),
      currentRevisionId: String(row.memory_current_revision_id),
      indexStatus: memoryIndexStatusSchema.parse(row.memory_index_status),
      revision: this.searchRevisionFromRow(row, relations),
      feedbackSummary: feedbackSummaries.get(revisionId) ?? emptyFeedbackSummary(revisionId),
    };
  }

  public getMemory(
    memoryId: string,
    options: { revisionId?: string; atTime?: string; includeDeletedSpace?: boolean } = {},
  ): MemoryRecord {
    const memory = this.getRow('SELECT * FROM memories WHERE id = ?', memoryId);
    if (!memory) throw new Error(`Memory not found: ${memoryId}`);
    if (!options.includeDeletedSpace) this.assertSpace(String(memory.space_id));
    let revision: Row | undefined;
    if (options.revisionId) {
      revision = this.getRow(
        'SELECT *, id AS revision_id FROM memory_revisions WHERE id = ? AND memory_id = ?',
        options.revisionId,
        memoryId,
      );
    } else if (options.atTime) {
      revision = this.getRow(
        `SELECT *, id AS revision_id FROM memory_revisions
           WHERE memory_id = ? AND recorded_at <= ?
           ORDER BY revision_number DESC LIMIT 1`,
        memoryId,
        options.atTime,
      );
    } else {
      revision = this.getRow(
        'SELECT *, id AS revision_id FROM memory_revisions WHERE id = ?',
        String(memory.current_revision_id),
      );
    }
    if (!revision) throw new Error('No memory revision exists at the requested point in time');
    let state: MemoryState | undefined;
    if (options.atTime) {
      const stateRow = this.getRow(
        `SELECT state FROM memory_state_events
         WHERE memory_id = ? AND recorded_at <= ?
         ORDER BY recorded_at DESC, event_number DESC LIMIT 1`,
        memoryId,
        options.atTime,
      );
      if (!stateRow) throw new Error('No memory state exists at the requested point in time');
      state = memoryStateSchema.parse(stateRow.state);
    }
    return this.memoryFromRows(memory, revision, state, options.atTime);
  }

  // Reranking can outlive the lexical pass. Check both job state and the
  // selected text before returning a reference to a possibly re-split segment.
  public isStablePassage(segment: RankedSegment): boolean {
    return !!this.getRow(
      `SELECT 1 FROM memory_segments WHERE id = ? AND revision_id = ? AND path = ? AND text = ?
       AND NOT EXISTS (SELECT 1 FROM index_jobs WHERE revision_id = ?
         AND status IN ('pending','running') AND embedding_generation_id IS NULL)`,
      segment.segmentId,
      segment.revisionId,
      segment.path,
      segment.text,
      segment.revisionId,
    );
  }

  public hasRunningIndexJob(revisionId: string): boolean {
    return !!this.getRow(
      "SELECT 1 FROM index_jobs WHERE revision_id = ? AND status = 'running' AND embedding_generation_id IS NULL",
      revisionId,
    );
  }

  public readIndexedPassage(
    memoryId: string,
    revisionId: string,
    ref: string,
  ): { path: string; text: string } {
    const ordinal = ref.split(':', 1)[0];
    const id = `${revisionId}:${ordinal}`;
    const row = this.getRow(
      'SELECT path, text FROM memory_segments WHERE id = ? AND memory_id = ? AND revision_id = ?',
      id,
      memoryId,
      revisionId,
    );
    const path = String(row?.path ?? '');
    const text = String(row?.text ?? '');
    if (!row || passageRef(id, path, text) !== ref) {
      throw new Error('Matched passage is unavailable. Search again to obtain a new reference.');
    }
    return { path, text };
  }

  public getMemoryByLogicalKey(
    spaceId: string,
    logicalKeyInput: string,
    atTime?: string,
  ): LogicalMemoryResolution {
    this.assertSpace(spaceId);
    const logicalKey = normalizeLogicalKey(logicalKeyInput);
    if (!logicalKey) throw new Error('logicalKey must contain non-whitespace text');
    const matched = this.getRow(
      'SELECT * FROM memories WHERE space_id = ? AND logical_key = ?',
      spaceId,
      logicalKey,
    );
    if (!matched) {
      throw new Error(`Logical memory not found in space ${spaceId}: ${logicalKey}`);
    }
    const matchedMemoryId = String(matched.id);
    const canonicalMemoryId = this.resolveCanonicalMemoryId(matchedMemoryId, atTime);
    return {
      logicalKey,
      matchedMemoryId,
      redirected: matchedMemoryId !== canonicalMemoryId,
      memory: this.getMemory(canonicalMemoryId, atTime ? { atTime } : {}),
    };
  }

  public getMemoriesByRevisionIds(
    revisionIds: string[],
    atTime?: string,
    includeSourceMetadata = false,
  ): Map<string, MemorySearchRecord> {
    const uniqueRevisionIds = [...new Set(revisionIds)];
    const records = new Map<string, MemorySearchRecord>();
    if (uniqueRevisionIds.length === 0) return records;

    const revisionPlaceholders = uniqueRevisionIds.map(() => '?').join(',');
    const rows = this.allRows(
      `SELECT ${joinedMemoryColumns}, ${searchRevisionColumns}
       FROM memory_revisions r
       JOIN memories m ON m.id = r.memory_id
       JOIN spaces space ON space.id = m.space_id AND space.deleted_at IS NULL
       WHERE r.id IN (${revisionPlaceholders})`,
      ...uniqueRevisionIds,
    );
    const relations = this.loadRevisionRelations(
      rows.map((row) => String(row.revision_id)),
      includeSourceMetadata,
    );
    const feedbackSummaries = this.loadFeedbackSummaries(
      rows.map((row) => String(row.revision_id)),
      atTime,
    );
    const identities = this.loadIdentityInfo(rows, atTime);
    const statesByMemoryId = new Map<string, MemoryState>();
    if (atTime && rows.length > 0) {
      const memoryIds = [...new Set(rows.map((row) => String(row.memory_record_id)))];
      const memoryPlaceholders = memoryIds.map(() => '?').join(',');
      for (const row of this.allRows(
        `SELECT event.memory_id, event.state
         FROM memory_state_events event
         JOIN (
           SELECT memory_id, MAX(event_number) AS event_number
           FROM memory_state_events
           WHERE memory_id IN (${memoryPlaceholders}) AND recorded_at <= ?
           GROUP BY memory_id
         ) latest
           ON latest.memory_id = event.memory_id AND latest.event_number = event.event_number`,
        ...memoryIds,
        atTime,
      )) {
        statesByMemoryId.set(String(row.memory_id), memoryStateSchema.parse(row.state));
      }
    }

    for (const row of rows) {
      const memoryId = String(row.memory_record_id);
      const historicalState = atTime ? statesByMemoryId.get(memoryId) : undefined;
      if (atTime && !historicalState) continue;
      const record = this.searchMemoryFromJoinedRow(
        row,
        relations,
        feedbackSummaries,
        identities,
        historicalState,
      );
      records.set(record.revision.id, record);
    }
    return records;
  }

  private getMemoriesByIdsAtTime(
    memoryIds: string[],
    atTime: string,
  ): Map<string, MemorySearchRecord> {
    const uniqueMemoryIds = [...new Set(memoryIds)];
    const records = new Map<string, MemorySearchRecord>();
    if (uniqueMemoryIds.length === 0) return records;

    const placeholders = uniqueMemoryIds.map(() => '?').join(',');
    const rows = this.allRows(
      `SELECT ${joinedMemoryColumns}, ${searchRevisionColumns}
       FROM memories m
       JOIN (
         SELECT memory_id, MAX(revision_number) AS revision_number
         FROM memory_revisions
         WHERE memory_id IN (${placeholders}) AND recorded_at <= ?
         GROUP BY memory_id
       ) latest ON latest.memory_id = m.id
       JOIN memory_revisions r
         ON r.memory_id = latest.memory_id AND r.revision_number = latest.revision_number`,
      ...uniqueMemoryIds,
      atTime,
    );
    const revisionIds = rows.map((row) => String(row.revision_id));
    const relations: RevisionRelations = {
      tagsByRevisionId: this.loadRevisionTags(revisionIds),
      sourcesByRevisionId: new Map(),
    };
    const feedbackSummaries = this.loadFeedbackSummaries(
      rows.map((row) => String(row.revision_id)),
      atTime,
    );
    const identities = this.loadIdentityInfo(rows, atTime);
    const statesByMemoryId = new Map<string, MemoryState>();
    for (const row of this.allRows(
      `SELECT event.memory_id, event.state
       FROM memory_state_events event
       JOIN (
         SELECT memory_id, MAX(event_number) AS event_number
         FROM memory_state_events
         WHERE memory_id IN (${placeholders}) AND recorded_at <= ?
         GROUP BY memory_id
       ) latest
         ON latest.memory_id = event.memory_id AND latest.event_number = event.event_number`,
      ...uniqueMemoryIds,
      atTime,
    )) {
      statesByMemoryId.set(String(row.memory_id), memoryStateSchema.parse(row.state));
    }
    for (const row of rows) {
      const memoryId = String(row.memory_record_id);
      const state = statesByMemoryId.get(memoryId);
      if (!state) continue;
      records.set(
        memoryId,
        this.searchMemoryFromJoinedRow(row, relations, feedbackSummaries, identities, state),
      );
    }
    return records;
  }

  public getHistory(memoryId: string): MemoryRevision[] {
    if (!this.prepare('SELECT 1 FROM memories WHERE id = ?').get(memoryId)) {
      throw new Error(`Memory not found: ${memoryId}`);
    }
    const rows = this.allRows(
      `SELECT *, id AS revision_id FROM memory_revisions
           WHERE memory_id = ? ORDER BY revision_number DESC`,
      memoryId,
    );
    const relations = this.loadRevisionRelations(rows.map((row) => String(row.revision_id)));
    return rows.map((row) => this.revisionFromRow(row, relations));
  }

  public getHistoryPage(
    memoryId: string,
    options: {
      beforeRevisionNumber?: number;
      includeContent: boolean;
      limit: number;
    },
  ): MemoryHistoryPage {
    const memory = this.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    if (!memory) {
      throw new Error(`Memory not found: ${memoryId}`);
    }
    this.assertSpace(String(memory.space_id));
    const columns = options.includeContent
      ? `id AS revision_id, revision_number, parent_revision_id, title, kind, content_json,
         metadata_json, salience, confidence, observed_at, valid_from, valid_to, expires_at,
         review_after, recorded_at, actor`
      : `id AS revision_id, revision_number, parent_revision_id, title, kind, salience,
         confidence, observed_at, valid_from, valid_to, expires_at, review_after, recorded_at,
         actor`;
    const rows = this.allRows(
      `SELECT ${columns}
       FROM memory_revisions
       WHERE memory_id = ? ${options.beforeRevisionNumber ? 'AND revision_number < ?' : ''}
       ORDER BY revision_number DESC
       LIMIT ?`,
      memoryId,
      ...(options.beforeRevisionNumber ? [options.beforeRevisionNumber] : []),
      options.limit + 1,
    );
    const hasMore = rows.length > options.limit;
    const pageRows = rows.slice(0, options.limit);
    const relations = this.loadRevisionRelations(
      pageRows.map((row) => String(row.revision_id)),
      options.includeContent,
    );
    return {
      revisions: pageRows.map((row) =>
        this.historyRevisionFromRow(row, relations, options.includeContent),
      ),
      hasMore,
    };
  }

  // Read only the revisions already authorized and selected for this result page.
  public preferenceExcerpts(ids: string[], limit: number): Map<string, string> {
    const excerpts = new Map<string, string>();
    for (const row of this.allRows(
      `SELECT id,content_json FROM memory_revisions
      WHERE kind='user-preference' AND id IN (SELECT value FROM json_each(?))`,
      JSON.stringify(ids),
    )) {
      const content = parseJsonValue(String(row.content_json));
      if (
        !content ||
        typeof content !== 'object' ||
        Array.isArray(content) ||
        typeof content.rule !== 'string' ||
        !content.rule.trim()
      )
        continue;
      const { appliesTo, evidence, ...preference } = content;
      // Preserve custom qualifiers too. Never silently truncate an exception.
      const text = JSON.stringify(preference);
      excerpts.set(
        String(row.id),
        text.length <= limit
          ? text
          : 'Read this preference with memory_get before applying it (rule or qualifications exceed excerpt limit).',
      );
    }
    return excerpts;
  }

  public preferenceIndex(
    spaceId: string,
    shown: string[],
    rankedIds?: string[],
    matches?: Map<string, number>,
  ) {
    const from = `FROM memories m JOIN memory_revisions r ON r.id=m.current_revision_id
      JOIN spaces s ON s.id=m.space_id AND s.deleted_at IS NULL
      WHERE m.space_id=? AND ${currentPreference}`;
    const count = Number(this.allRows(`SELECT count(*) AS total ${from}`, spaceId)[0]?.total ?? 0);
    const topics: string[] = [];
    if (!rankedIds || count === 0) return { count, topics };
    // Rank before the scan limit so an old matching rule can still surface.
    // Unranked rules fill any remaining slots in most-recent-first order.
    const rank = rankedIds.length
      ? 'COALESCE((SELECT key FROM json_each(?) WHERE value=m.id), 2147483647),'
      : '';
    const omit = shown.length ? `AND m.id NOT IN (${shown.map(() => '?').join(',')})` : '';
    const rows = this.allRows(
      `SELECT r.id AS rid,
        ${matches?.size ? "json_extract(r.content_json,'$.appliesTo') AS labels," : ''}
        (SELECT trim(value) FROM json_each(r.content_json,'$.appliesTo')
        WHERE type='text' AND length(trim(value)) BETWEEN 1 AND 56 ORDER BY key LIMIT 1) AS topic
      ${from} AND ${hasPreferenceRule} ${omit}
      ORDER BY ${rank} m.updated_at DESC, m.id DESC LIMIT 32`,
      spaceId,
      ...shown,
      ...(rankedIds.length ? [JSON.stringify(rankedIds)] : []),
    );
    for (const { topic: primary, rid, labels } of rows) {
      const match = matches?.get(String(rid));
      const selected = match === undefined ? undefined : JSON.parse(String(labels))[match];
      // A stale alias or a duplicate suggestion must not hide a distinct primary.
      for (const label of [selected, primary]) {
        if (typeof label !== 'string') continue;
        const topic = label.trim();
        if (!validTopic(topic) || topics.includes(topic)) continue;
        topics.push(topic);
        break;
      }
      if (topics.length === 4) break;
    }
    return { count, topics };
  }

  public listMemories(filters: MemoryListFilters = {}): MemoryListPage {
    const clauses: string[] = [
      'EXISTS (SELECT 1 FROM spaces space WHERE space.id = m.space_id AND space.deleted_at IS NULL)',
    ];
    const parameters: SQLInputValue[] = [];
    if (filters.spaceId) {
      clauses.push('m.space_id = ?');
      parameters.push(filters.spaceId);
    }
    if (filters.spaceIds !== undefined) {
      if (filters.spaceIds.length === 0) clauses.push('0 = 1');
      else {
        clauses.push(`m.space_id IN (${filters.spaceIds.map(() => '?').join(',')})`);
        parameters.push(...filters.spaceIds);
      }
    }
    if (filters.state) {
      clauses.push('m.state = ?');
      parameters.push(filters.state);
    } else {
      clauses.push("m.state = 'active'");
    }
    if (filters.kind) {
      clauses.push('r.kind = ?');
      parameters.push(filters.kind);
    }
    if (filters.preferenceTopics) {
      clauses.push(
        currentPreference,
        hasPreferenceRule,
        `EXISTS (SELECT 1 FROM json_each(r.content_json,'$.appliesTo')
        WHERE type='text' AND trim(value) IN (${filters.preferenceTopics.map(() => '?').join(',')}))`,
      );
      parameters.push(...filters.preferenceTopics);
    }
    if (filters.cursor) {
      const cursor = decodeListCursor(filters.cursor);
      clauses.push('(m.updated_at < ? OR (m.updated_at = ? AND m.id < ?))');
      parameters.push(cursor.updatedAt, cursor.updatedAt, cursor.id);
    }
    for (const tag of normalizeTags(filters.tags)) {
      clauses.push(
        'EXISTS (SELECT 1 FROM revision_tags rt WHERE rt.revision_id = r.id AND rt.tag = ?)',
      );
      parameters.push(tag);
    }
    if (filters.feedbackStatus) {
      if (filters.feedbackStatus === 'unreviewed') {
        clauses.push(`${latestContentSignal} IS NULL`);
      } else if (filters.feedbackStatus === 'verified') {
        clauses.push(`${latestContentSignal} = 'verified'`);
      } else if (filters.feedbackStatus === 'supported') {
        clauses.push(`${latestContentSignal} = 'correct'`);
      } else {
        clauses.push(`${latestContentSignal} IN ('incorrect', 'stale', 'contradicted')`);
      }
    }
    const limit = Math.min(filters.limit ?? (filters.preferenceTopics ? 8 : 50), 200);
    parameters.push(limit + 1);
    const rows = this.allRows(
      `SELECT ${joinedMemoryColumns},
              r.id AS revision_id,
              r.revision_number,
              r.title,
              r.kind,
              r.salience,
              r.confidence,
              r.valid_from,
              r.valid_to,
              r.expires_at,
              r.review_after
              ${filters.preferenceTopics ? ', r.content_json' : ''}
         FROM memories m JOIN memory_revisions r ON r.id = m.current_revision_id
         WHERE ${clauses.join(' AND ')}
         ORDER BY m.updated_at DESC, m.id DESC LIMIT ?`,
      ...parameters,
    );
    const hasMore = rows.length > limit;
    const pageRows = rows.slice(0, limit);
    const revisionIds = pageRows.map((row) => String(row.revision_id));
    const tagsByRevisionId = this.loadRevisionTags(revisionIds);
    const feedbackSummaries = this.loadFeedbackSummaries(revisionIds);
    const identities = this.loadIdentityInfo(pageRows);
    const items = pageRows.map((row) => {
      const summary = this.summaryMemoryFromJoinedRow(
        row,
        tagsByRevisionId,
        feedbackSummaries,
        identities,
      );
      if (!filters.preferenceTopics) return summary;
      const content = parseJsonValue(String(row.content_json));
      if (!content || typeof content !== 'object' || Array.isArray(content)) return summary;
      const { evidence, ...preference } = content;
      return { ...summary, preference };
    });
    const last = pageRows.at(-1);
    return {
      items,
      nextCursor:
        hasMore && last
          ? encodeListCursor(String(last.memory_updated_at), String(last.memory_record_id))
          : null,
    };
  }

  public setState(memoryId: string, state: MemoryState): MemoryRecord {
    const current = this.getMemory(memoryId);
    if (state === 'active' && current.canonicalMemoryId) {
      throw new Error(
        `Merged memories cannot be restored; use canonical memory ${current.canonicalMemoryId}`,
      );
    }
    if (current.state === 'deleted' && state !== 'deleted') {
      throw new Error('Deleted memories cannot be restored or archived');
    }
    if (current.state === state) return current;
    const latestEvent = this.requireRow(
      `SELECT recorded_at FROM memory_state_events
       WHERE memory_id = ? ORDER BY event_number DESC LIMIT 1`,
      memoryId,
    );
    const previousTimestamp = Date.parse(String(latestEvent.recorded_at));
    const timestamp = new Date(Math.max(Date.now(), previousTimestamp + 1)).toISOString();
    transaction(this.database, () => {
      const redirectGuard =
        state === 'active'
          ? `AND NOT EXISTS (
               SELECT 1 FROM memory_redirect_events redirect
               WHERE redirect.source_memory_id = memories.id
             )`
          : '';
      const result = this.database
        .prepare(
          `UPDATE memories SET state = ?, updated_at = ?
           WHERE id = ? AND state = ? ${redirectGuard}`,
        )
        .run(state, timestamp, memoryId, current.state);
      if (result.changes !== 1) {
        const canonicalMemoryId = state === 'active' ? this.redirectTarget(memoryId) : null;
        if (canonicalMemoryId) {
          throw new Error(
            `Merged memories cannot be restored; use canonical memory ${canonicalMemoryId}`,
          );
        }
        throw new Error('Memory state changed concurrently');
      }
      this.database
        .prepare(
          `INSERT INTO memory_state_events(id, memory_id, event_number, state, recorded_at)
           SELECT ?, ?, COALESCE(MAX(event_number), 0) + 1, ?, ?
           FROM memory_state_events WHERE memory_id = ?`,
        )
        .run(randomUUID(), memoryId, state, timestamp, memoryId);
      this.updateCurrentVectorState('memory', memoryId);
    });
    return this.getMemory(memoryId);
  }

  private retryLexicalIndexJobs(revisionId?: string): void {
    this.prepare(
      `UPDATE index_jobs SET status = 'pending'
       WHERE id IN (
         SELECT (SELECT id FROM index_jobs WHERE revision_id = m.current_revision_id
                 AND embedding_generation_id IS NULL ORDER BY created_at DESC, rowid DESC LIMIT 1)
         FROM memories m WHERE m.index_status = 'lexical-only' AND m.state != 'deleted'
         ${revisionId ? 'AND m.current_revision_id = ?' : ''}
       ) AND status = 'complete' AND ${RETRYABLE_INDEX_JOB}`,
    ).run(...(revisionId ? [revisionId] : []));
  }

  public markIndexStatus(
    revisionId: string,
    status: IndexStatus,
    error?: string,
    claimedJob?: { id: string; status?: 'complete' | 'failed' },
    requireActiveProfile = false,
  ): void {
    const timestamp = now();
    transaction(this.database, () => {
      if (requireActiveProfile && !this.acceptsEmbeddingProfile()) {
        this.deferIndexJob(revisionId);
        return;
      }
      this.database
        .prepare(
          `UPDATE memories SET index_status = ?, updated_at = updated_at
           WHERE current_revision_id = ?`,
        )
        .run(status, revisionId);
      const jobStatus =
        claimedJob?.status ??
        (status === 'ready' || status === 'lexical-only' ? 'complete' : 'failed');
      if (claimedJob) {
        this.database
          .prepare(
            `UPDATE index_jobs SET status = ?, error = ?, updated_at = ?
             WHERE id = ? AND status IN ('pending', 'running')`,
          )
          .run(jobStatus, error ?? null, timestamp, claimedJob.id);
      } else {
        this.database
          .prepare(
            `UPDATE index_jobs SET status = ?, error = ?, updated_at = ?
             WHERE revision_id = ? AND status IN ('pending', 'running')`,
          )
          .run(jobStatus, error ?? null, timestamp, revisionId);
      }
      if (status === 'lexical-only' && error && jobStatus === 'complete') {
        this.retryLexicalIndexJobs(revisionId);
      }
    });
  }

  public indexSegments(
    revisionId: string,
    segments: SegmentRecord[],
    title: string | null,
    tags: string[],
    options: {
      reuseLexical?: boolean;
      preserveExisting?: boolean;
      requireActiveProfile?: boolean;
    } = {},
  ): void {
    transaction(this.database, () => {
      const preserveExisting =
        options.preserveExisting ||
        (options.requireActiveProfile && !this.acceptsEmbeddingProfile());
      const prior = this.allRows(
        'SELECT id, path, content_hash, token_count FROM memory_segments WHERE revision_id = ? ORDER BY ordinal',
        revisionId,
      );
      if (prior.length > 0) {
        if (preserveExisting) return;
        // Exact tokenization usually changes only the estimates from the lexical pass.
        if (
          options.reuseLexical &&
          prior.length === segments.length &&
          !this.getRow(
            "SELECT 1 FROM index_jobs WHERE revision_id = ? AND status IN ('complete','failed') LIMIT 1",
            revisionId,
          ) &&
          segments.every(
            (segment, i) =>
              segment.id === prior[i]?.id &&
              segment.path === prior[i]?.path &&
              segment.contentHash === prior[i]?.content_hash,
          )
        ) {
          const update = this.prepare('UPDATE memory_segments SET token_count = ? WHERE id = ?');
          for (const [i, segment] of segments.entries()) {
            if (segment.tokenCount !== prior[i]?.token_count)
              update.run(segment.tokenCount, segment.id);
          }
          return;
        }
        if (this.vectorAvailable) {
          const removeVector = this.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
          const removeCurrentVector = this.prepare(
            'DELETE FROM memory_current_vectors WHERE segment_id = ?',
          );
          for (const row of prior) {
            removeVector.run(String(row.id));
            removeCurrentVector.run(String(row.id));
          }
        }
        this.prepare('DELETE FROM memory_fts WHERE revision_id = ?').run(revisionId);
        this.prepare('DELETE FROM memory_segments WHERE revision_id = ?').run(revisionId);
      }
      const insertSegment = this.prepare(
        `INSERT INTO memory_segments(
          id, memory_id, revision_id, space_id, ordinal, path, text, token_count, content_hash
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      );
      const insertFts = this.prepare(
        `INSERT INTO memory_fts(segment_id, memory_id, revision_id, space_id, title, text, tags)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
      );
      for (const segment of segments) {
        insertSegment.run(
          segment.id,
          segment.memoryId,
          segment.revisionId,
          segment.spaceId,
          segment.ordinal,
          segment.path,
          segment.text,
          segment.tokenCount,
          segment.contentHash,
        );
        insertFts.run(
          segment.id,
          segment.memoryId,
          segment.revisionId,
          segment.spaceId,
          title ?? '',
          segment.text,
          tags.join(' '),
        );
      }
      this.projectSegmentTimes(revisionId);
    });
  }

  private projectSegmentTimes(revisionId: string): void {
    const revision = this.requireRow(
      'SELECT observed_at FROM memory_revisions WHERE id = ?',
      revisionId,
    );
    const segments = this.allRows(
      'SELECT id, path, text FROM memory_segments WHERE revision_id = ?',
      revisionId,
    ).map((row) => ({ id: String(row.id), path: String(row.path), text: String(row.text) }));
    const insert = this.prepare(
      'INSERT OR IGNORE INTO memory_segment_times(segment_id, start_at, end_at, basis, passage_start, passage_end) VALUES (?, ?, ?, ?, ?, ?)',
    );
    for (const anchor of segmentTimes(segments, optionalString(revision.observed_at))) {
      insert.run(
        anchor.segmentId,
        anchor.start,
        anchor.end,
        anchor.basis,
        anchor.passageStart,
        anchor.passageEnd,
      );
    }
    this.prepare('INSERT OR IGNORE INTO memory_temporal_revisions(revision_id) VALUES (?)').run(
      revisionId,
    );
  }

  public temporalCandidates(
    query: string,
    filters: CandidateFilters,
    windows: TimeWindow[],
    limit: number,
  ): RankedSegment[] {
    if (windows.length === 0 || filters.spaceIds?.length === 0) return [];
    const terms = [...new Set(query.normalize('NFKC').match(/[\p{L}\p{N}_-]+/gu) ?? [])];
    if (terms.length === 0) return [];
    const match = terms.map((term) => `"${term.replaceAll('"', '""')}"`).join(' OR ');
    const candidates = this.candidateClauses(filters);
    const missing = `SELECT r.id AS revision_id
      FROM memories m JOIN memory_revisions r ON r.memory_id = m.id
      WHERE ${candidates.sql}
      AND NOT EXISTS (SELECT 1 FROM memory_temporal_revisions p WHERE p.revision_id = r.id)
      AND EXISTS (SELECT 1 FROM memory_segments s WHERE s.revision_id = r.id)`;
    const read = () =>
      this.readTemporalCandidates(match, candidates, filters.spaceIds ?? [], windows, limit);

    // Check completeness and read under the same snapshot. If work is needed,
    // recheck eligibility under the write lock and read the completed projection there.
    const projected = transaction(
      this.database,
      () => (this.getRow(`${missing} LIMIT 1`, ...candidates.parameters) ? undefined : read()),
      'DEFERRED',
    );
    if (projected !== undefined) return projected;
    return transaction(this.database, () => {
      for (const row of this.allRows(missing, ...candidates.parameters)) {
        this.projectSegmentTimes(String(row.revision_id));
      }
      return read();
    });
  }

  private readTemporalCandidates(
    match: string,
    candidates: CandidateClauses,
    spaceIds: string[],
    windows: TimeWindow[],
    limit: number,
  ): RankedSegment[] {
    const overlaps = windows.map(() => '(t.start_at < ? AND t.end_at > ?)').join(' OR ');
    const windowParameters = windows.flatMap((window) => [window.end, window.start]);
    const rankedRows = this.allRows(
      `WITH matching_times AS MATERIALIZED (
        SELECT segment_id, start_at, end_at, basis,
          ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY CASE basis WHEN 'content' THEN 0 ELSE 1 END, start_at) AS ordinal
        FROM memory_segment_times t WHERE ${overlaps}
      ) SELECT s.id segment_id, s.memory_id, s.revision_id, s.path, s.text,
        t.start_at, t.end_at, t.basis, bm25(memory_fts, 0.0, 0.0, 0.0, 0.0, 2.0, 1.0, 0.5) rank_value
      FROM memory_fts f JOIN memory_segments s ON s.id = f.segment_id
      JOIN matching_times t ON t.segment_id = s.id AND t.ordinal = 1
      JOIN memory_revisions r ON r.id = s.revision_id JOIN memories m ON m.id = s.memory_id
      WHERE memory_fts MATCH ? AND ${candidates.sql}
      ORDER BY rank_value, CASE t.basis WHEN 'content' THEN 0 ELSE 1 END, s.id, t.start_at LIMIT ?`,
      ...windowParameters,
      match,
      ...candidates.parameters,
      limit,
    );
    // A dated-evidence channel must also work when full-text tokenization cannot
    // match the query's script (or when the wording is a paraphrase).
    if (rankedRows.length === 0) {
      const scopeJoin = spaceIds.length
        ? `JOIN memory_segments scoped ON scoped.id = t.segment_id
           JOIN memories scoped_memory ON scoped_memory.id = scoped.memory_id`
        : '';
      const scopeFilter = spaceIds.length
        ? `AND scoped_memory.space_id IN (${spaceIds.map(() => '?').join(',')})`
        : '';
      const datedRows = this.allRows(
        `WITH matching_times AS MATERIALIZED (
          SELECT segment_id, start_at, end_at, basis,
            ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY CASE basis WHEN 'content' THEN 0 ELSE 1 END, start_at) AS ordinal
          FROM memory_segment_times t ${scopeJoin} WHERE (${overlaps}) ${scopeFilter}
        ) SELECT s.id segment_id, s.memory_id, s.revision_id, s.path, s.text,
          t.start_at, t.end_at, t.basis, 1.0 rank_value
        FROM memory_segments s JOIN matching_times t ON t.segment_id = s.id AND t.ordinal = 1
        JOIN memory_revisions r ON r.id = s.revision_id JOIN memories m ON m.id = s.memory_id
        WHERE ${candidates.sql}
        ORDER BY CASE t.basis WHEN 'content' THEN 0 ELSE 1 END, s.id LIMIT ?`,
        ...windowParameters,
        ...spaceIds,
        ...candidates.parameters,
        limit,
      );
      rankedRows.push(...datedRows);
    }
    const spans = new Map<string, Array<{ start: number; end: number }>>();
    if (rankedRows.length > 0) {
      const anchors = this.allRows(
        `SELECT t.segment_id, t.passage_start, t.passage_end FROM memory_segment_times t
         WHERE t.segment_id IN (${rankedRows.map(() => '?').join(',')}) AND (${overlaps})`,
        ...rankedRows.map((row) => String(row.segment_id)),
        ...windowParameters,
      );
      for (const anchor of anchors) {
        const id = String(anchor.segment_id);
        const list = spans.get(id) ?? [];
        list.push({ start: Number(anchor.passage_start), end: Number(anchor.passage_end) });
        spans.set(id, list);
      }
    }
    return rankedRows.map((row) => {
      const original = String(row.text);
      const text = passageText(
        { id: String(row.segment_id), path: String(row.path), text: original },
        spans.get(String(row.segment_id)) ?? [{ start: 0, end: original.length }],
      );
      return {
        segmentId: String(row.segment_id),
        memoryId: String(row.memory_id),
        revisionId: String(row.revision_id),
        path: String(row.path),
        text,
        ...(text !== original ? { originalText: original } : {}),
        rankValue: Number(row.rank_value),
        timeMatch: {
          start: String(row.start_at),
          end: String(row.end_at),
          basis: row.basis === 'content' ? 'content' : 'observed',
        },
      };
    });
  }

  public indexVectors(
    segments: SegmentRecord[],
    vectors: ReadonlyArray<ArrayLike<number>>,
    modelProfileId: string,
    requireActiveProfile = false,
  ): boolean {
    if (!this.vectorAvailable) throw new Error('sqlite-vec is unavailable');
    if (segments.length !== vectors.length) throw new Error('Segment/vector count mismatch');
    return transaction(this.database, () => {
      if (requireActiveProfile && !this.acceptsEmbeddingProfile(modelProfileId)) return false;
      const remove = this.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
      const removeCurrent = this.prepare('DELETE FROM memory_current_vectors WHERE segment_id = ?');
      const segmentExists = this.prepare(
        'SELECT 1 FROM memory_segments WHERE id = ? AND revision_id = ?',
      );
      const insert = this.prepare(
        `INSERT INTO memory_vectors(segment_id, embedding, model_profile_id)
         VALUES (?, ?, ?)`,
      );
      const insertCurrent = this.prepare(
        `INSERT INTO memory_current_vectors(
           segment_id, embedding, model_profile_id, memory_id, space_id,
           memory_state, space_state, kind, confidence, salience,
           valid_from, valid_to, expires_at, recorded_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS REAL), CAST(? AS REAL), ?, ?, ?, ?)`,
      );
      const markProfile = this.prepare(
        'UPDATE memory_segments SET model_profile_id = ? WHERE id = ?',
      );
      const firstSegment = segments[0];
      if (!firstSegment) return true;
      const current = this.requireRow(
        `SELECT memory.id AS memory_id,
                memory.current_revision_id,
                memory.state AS memory_state,
                memory.space_id,
                CASE WHEN space.deleted_at IS NULL THEN 'active' ELSE 'deleted' END AS space_state,
                revision.kind,
                revision.confidence,
                revision.salience,
                revision.valid_from,
                revision.valid_to,
                revision.expires_at,
                revision.recorded_at
         FROM memories memory
         JOIN memory_revisions revision ON revision.id = ? AND revision.memory_id = memory.id
         JOIN spaces space ON space.id = memory.space_id`,
        firstSegment.revisionId,
      );
      const isCurrentRevision = String(current.current_revision_id) === firstSegment.revisionId;
      for (let index = 0; index < segments.length; index += 1) {
        const segment = segments[index];
        const vector = vectors[index];
        if (!segment || !vector) throw new Error('Missing segment or vector');
        if (!segmentExists.get(segment.id, segment.revisionId)) {
          throw new Error('Memory revision was deleted while semantic indexing was running');
        }
        remove.run(segment.id);
        removeCurrent.run(segment.id);
        const vectorBlob = float32Buffer(vector);
        insert.run(segment.id, vectorBlob, modelProfileId);
        if (isCurrentRevision) {
          insertCurrent.run(
            segment.id,
            vectorBlob,
            modelProfileId,
            String(current.memory_id),
            String(current.space_id),
            String(current.memory_state),
            String(current.space_state),
            optionalString(current.kind) ?? '',
            optionalNumber(current.confidence) ?? -1,
            optionalNumber(current.salience) ?? -1,
            optionalString(current.valid_from) ?? '',
            optionalString(current.valid_to) ?? VECTOR_UNBOUNDED_FUTURE,
            optionalString(current.expires_at) ?? VECTOR_UNBOUNDED_FUTURE,
            String(current.recorded_at),
          );
        }
        markProfile.run(modelProfileId, segment.id);
      }
      return true;
    });
  }

  public acceptsEmbeddingProfile(
    id = embeddingProfileId(configuredEmbeddingProfile(this.config)),
  ): boolean {
    const active = this.getRow('SELECT id FROM embedding_index_generations WHERE is_current = 1');
    return !active || active.id === id;
  }

  public deferIndexJob(revisionId: string): void {
    this.prepare(
      `UPDATE index_jobs SET status = 'pending', claim_owner = NULL, error = NULL, updated_at = ?
       WHERE revision_id = ? AND status = 'running' AND embedding_generation_id IS NULL`,
    ).run(now(), revisionId);
  }

  private get canRetryEmbeddings(): boolean {
    return this.config.modelsEnabled && this.vectorAvailable;
  }

  public recoverExpiredIndexJobs(): void {
    // Older builds do not record ownership. Only those jobs expire by age.
    const owners = this.allRows(
      `SELECT DISTINCT claim_owner FROM index_jobs WHERE status = 'running'
       AND (claim_owner IS NOT NULL OR julianday(updated_at) < julianday('now', '-15 minutes'))`,
    );
    for (const { claim_owner: owner } of owners) {
      if (
        typeof owner === 'string' &&
        (owner === this.claimOwner || !serverLeaseEnded(this.config.databasePath, owner))
      )
        continue;
      // Recheck ownership under the write lock. Another server may already
      // have recovered and claimed this work since the SELECT.
      this.prepare(
        `UPDATE index_jobs SET status = 'pending', claim_owner = NULL, updated_at = ?
         WHERE status = 'running' AND claim_owner IS ?
         AND (claim_owner IS NOT NULL OR julianday(updated_at) < julianday('now', '-15 minutes'))`,
      ).run(now(), owner === null ? null : String(owner));
    }
  }

  public hasPendingIndexJobs(): boolean {
    return Boolean(
      this.getRow(
        `SELECT 1 FROM index_jobs WHERE ${INDEX_JOB_DUE}
         AND (embedding_generation_id IS NULL OR embedding_generation_id = (
           SELECT id FROM embedding_index_generations
           WHERE id = ? AND is_current = 1 AND status = 'running'
         )) LIMIT 1`,
        Number(this.canRetryEmbeddings),
        this.config.modelsEnabled
          ? embeddingProfileId(configuredEmbeddingProfile(this.config))
          : null,
      ),
    );
  }

  public markRevisionIndexRunning(revisionId: string): boolean {
    return (
      this.database
        .prepare(
          `UPDATE index_jobs
         SET status = 'running', attempts = attempts + 1, error = NULL, updated_at = ?, claim_owner = ?
         WHERE revision_id = ? AND status = 'pending' AND embedding_generation_id IS NULL`,
        )
        .run(now(), this.claimOwner, revisionId).changes === 1
    );
  }

  public failClaimedIndexJob(jobId: string, error: string): void {
    this.database
      .prepare(
        `UPDATE index_jobs SET status = 'failed', error = ?, updated_at = ?
         WHERE id = ? AND status = 'running'`,
      )
      .run(error, now(), jobId);
  }

  public releaseClaimedIndexJob(jobId: string): void {
    this.prepare(
      "UPDATE index_jobs SET status = 'pending', claim_owner = NULL, updated_at = ? WHERE id = ? AND status = 'running'",
    ).run(now(), jobId);
  }

  public claimNextPendingRevision(
    createdBefore?: string,
    options: { embeddingGenerationId?: string; includeEmbeddingGenerations?: boolean } = {},
  ): ClaimedIndexJob | null {
    return transaction(this.database, () => {
      const generationFilter = options.embeddingGenerationId
        ? ' AND embedding_generation_id = ?'
        : options.includeEmbeddingGenerations === false
          ? ' AND embedding_generation_id IS NULL'
          : '';
      const parameters: SQLInputValue[] = [];
      if (createdBefore) parameters.push(createdBefore);
      if (options.embeddingGenerationId) parameters.push(options.embeddingGenerationId);
      const job = this.getRow(
        `SELECT id, revision_id, embedding_generation_id FROM index_jobs
         WHERE ${INDEX_JOB_DUE}${createdBefore ? ' AND created_at <= ?' : ''}${generationFilter}
         ORDER BY created_at, id LIMIT 1`,
        Number(this.canRetryEmbeddings),
        ...parameters,
      );
      if (!job) return null;
      const claimed = this.database
        .prepare(
          `UPDATE index_jobs
           SET status = 'running', attempts = attempts + 1, error = NULL, updated_at = ?, claim_owner = ?
           WHERE id = ? AND status = 'pending'`,
        )
        .run(now(), this.claimOwner, String(job.id));
      return claimed.changes === 1
        ? {
            id: String(job.id),
            revisionId: String(job.revision_id),
            embeddingGenerationId: optionalString(job.embedding_generation_id),
          }
        : null;
    });
  }

  public revisionForIndex(revisionId: string): MemoryRecord {
    const row = this.getRow('SELECT memory_id FROM memory_revisions WHERE id = ?', revisionId);
    if (!row) throw new Error(`Revision not found: ${revisionId}`);
    return this.getMemory(String(row.memory_id), { revisionId, includeDeletedSpace: true });
  }

  public segmentsForRevision(revisionId: string): SegmentRecord[] {
    return this.allRows(
      `SELECT id, memory_id, revision_id, space_id, ordinal, path, text, token_count, content_hash
       FROM memory_segments WHERE revision_id = ? ORDER BY ordinal`,
      revisionId,
    ).map((row) => ({
      id: String(row.id),
      memoryId: String(row.memory_id),
      revisionId: String(row.revision_id),
      spaceId: String(row.space_id),
      ordinal: Number(row.ordinal),
      path: String(row.path),
      text: String(row.text),
      tokenCount: Number(row.token_count),
      contentHash: String(row.content_hash),
    }));
  }

  private candidateClauses(filters: CandidateFilters, revisionAlias = 'r'): CandidateClauses {
    const clauses: string[] = [
      'EXISTS (SELECT 1 FROM spaces space WHERE space.id = m.space_id AND space.deleted_at IS NULL)',
    ];
    const parameters: SQLInputValue[] = [];
    const states = filters.states && filters.states.length > 0 ? filters.states : ['active'];
    const statePlaceholders = states.map(() => '?').join(',');
    if (filters.atTime) {
      clauses.push(
        `(SELECT state FROM memory_state_events state_event
          WHERE state_event.memory_id = m.id AND state_event.recorded_at <= ?
          ORDER BY state_event.recorded_at DESC, state_event.event_number DESC LIMIT 1)
          IN (${statePlaceholders})`,
      );
      parameters.push(filters.atTime, ...states);
    } else {
      clauses.push(`m.state IN (${statePlaceholders})`);
      parameters.push(...states);
    }
    if (filters.atTime) {
      clauses.push(`${revisionAlias}.recorded_at <= ?`);
      parameters.push(filters.atTime);
      clauses.push(
        `${revisionAlias}.revision_number = (SELECT MAX(r2.revision_number) FROM memory_revisions r2 WHERE r2.memory_id = m.id AND r2.recorded_at <= ?)`,
      );
      parameters.push(filters.atTime);
    } else {
      clauses.push(`m.current_revision_id = ${revisionAlias}.id`);
    }
    const validityPoint = filters.validAt ?? (filters.atTime ? undefined : now());
    if (validityPoint) {
      clauses.push(`(${revisionAlias}.valid_from IS NULL OR ${revisionAlias}.valid_from <= ?)`);
      clauses.push(`(${revisionAlias}.valid_to IS NULL OR ${revisionAlias}.valid_to > ?)`);
      parameters.push(validityPoint, validityPoint);
    }
    const expiryPoint = filters.atTime ?? now();
    clauses.push(`(${revisionAlias}.expires_at IS NULL OR ${revisionAlias}.expires_at > ?)`);
    parameters.push(expiryPoint);
    if (filters.spaceIds !== undefined) {
      if (filters.spaceIds.length === 0) clauses.push('0 = 1');
      else {
        clauses.push(`m.space_id IN (${filters.spaceIds.map(() => '?').join(',')})`);
        parameters.push(...filters.spaceIds);
      }
    }
    if (filters.kinds && filters.kinds.length > 0) {
      clauses.push(`${revisionAlias}.kind IN (${filters.kinds.map(() => '?').join(',')})`);
      parameters.push(...filters.kinds);
    }
    if (filters.minConfidence !== undefined) {
      clauses.push(`${revisionAlias}.confidence >= ?`);
      parameters.push(filters.minConfidence);
    }
    if (filters.minSalience !== undefined) {
      clauses.push(`${revisionAlias}.salience >= ?`);
      parameters.push(filters.minSalience);
    }
    for (const tag of normalizeTags(filters.tags)) {
      clauses.push(
        `EXISTS (SELECT 1 FROM revision_tags rt WHERE rt.revision_id = ${revisionAlias}.id AND rt.tag = ?)`,
      );
      parameters.push(tag);
    }
    return { sql: clauses.join(' AND '), parameters };
  }

  public exactCandidates(query: string, filters: CandidateFilters, limit: number): RankedSegment[] {
    const normalized = query.normalize('NFKC').trim();
    if (!normalized) return [];
    const candidates = this.candidateClauses(filters);
    const rows = this.allRows(
      `WITH exact_revisions AS (
         SELECT revision.id AS revision_id, 0 AS rank_value
         FROM memories memory
         JOIN memory_revisions revision ON revision.memory_id = memory.id
         WHERE memory.logical_key = ?
         UNION ALL
         SELECT revision.id AS revision_id, 1 AS rank_value
         FROM memories memory
         JOIN memory_revisions revision ON revision.memory_id = memory.id
         WHERE memory.id = ?
         UNION ALL
         SELECT revision.id AS revision_id, 2 AS rank_value
         FROM memory_revisions revision
         WHERE revision.title = ? COLLATE NOCASE
       ), ranked_exact AS (
         SELECT revision_id, MIN(rank_value) AS rank_value
         FROM exact_revisions
         GROUP BY revision_id
       )
       SELECT segment.id AS segment_id,
              segment.memory_id,
              segment.revision_id,
              segment.text,
              segment.path,
              exact.rank_value
       FROM ranked_exact exact
       JOIN memory_revisions r ON r.id = exact.revision_id
       JOIN memories m ON m.id = r.memory_id
       JOIN memory_segments segment ON segment.revision_id = r.id
         AND segment.ordinal = (
           SELECT MIN(first.ordinal)
           FROM memory_segments first
           WHERE first.revision_id = r.id
         )
       WHERE ${candidates.sql}
       ORDER BY exact.rank_value, r.recorded_at DESC
       LIMIT ?`,
      normalized,
      normalized,
      normalized,
      ...candidates.parameters,
      limit,
    );
    return rows.map((row) => ({
      segmentId: String(row.segment_id),
      memoryId: String(row.memory_id),
      revisionId: String(row.revision_id),
      text: String(row.text),
      path: String(row.path),
      rankValue: Number(row.rank_value),
    }));
  }

  public lexicalCandidates(
    query: string,
    filters: CandidateFilters,
    limit: number,
  ): RankedSegment[] {
    const terms = query.normalize('NFKC').match(/[\p{L}\p{N}_-]+/gu) ?? [];
    if (terms.length === 0) return [];
    const match = [...new Set(terms)].map((term) => `"${term.replaceAll('"', '""')}"`).join(' OR ');
    const candidates = this.candidateClauses(filters);
    const prefilterParameters: SQLInputValue[] = [];
    let prefilterSql = '';
    if (filters.spaceIds !== undefined) {
      if (filters.spaceIds.length === 0) {
        prefilterSql = ' AND 0 = 1';
      } else {
        prefilterSql = ` AND f.space_id IN (${filters.spaceIds.map(() => '?').join(',')})`;
        prefilterParameters.push(...filters.spaceIds);
      }
    }
    const rows = this.allRows(
      `SELECT f.segment_id AS segment_id,
              f.memory_id AS memory_id,
              f.revision_id AS revision_id,
              bm25(memory_fts, 0.0, 0.0, 0.0, 0.0, 2.0, 1.0, 0.5) AS rank_value
       FROM memory_fts f
       JOIN memories m ON m.id = f.memory_id
       JOIN memory_revisions r ON r.id = f.revision_id
       WHERE memory_fts MATCH ?${prefilterSql} AND ${candidates.sql}
       ORDER BY rank_value
       LIMIT ?`,
      match,
      ...prefilterParameters,
      ...candidates.parameters,
      limit,
    );
    if (rows.length === 0) return [];
    const segmentTexts = new Map<string, { text: string; path: string }>();
    const segmentIds = [...new Set(rows.map((row) => String(row.segment_id)))];
    for (let offset = 0; offset < segmentIds.length; offset += 500) {
      const batch = segmentIds.slice(offset, offset + 500);
      const segments = this.allRows(
        `SELECT id, text, path FROM memory_segments
         WHERE id IN (${batch.map(() => '?').join(',')})`,
        ...batch,
      );
      for (const segment of segments) {
        segmentTexts.set(String(segment.id), {
          text: String(segment.text ?? ''),
          path: String(segment.path ?? ''),
        });
      }
    }
    return rows.map((row) => {
      const segmentId = String(row.segment_id);
      return {
        segmentId,
        memoryId: String(row.memory_id),
        revisionId: String(row.revision_id),
        text: segmentTexts.get(segmentId)?.text ?? '',
        path: segmentTexts.get(segmentId)?.path ?? '',
        rankValue: Number(row.rank_value),
      };
    });
  }

  public phraseCandidates(
    query: string,
    filters: CandidateFilters,
    limit: number,
  ): RankedSegment[] {
    const phrase = query.trim().replace(/^"([^"]+)"$/u, '$1');
    if (!phrase) return [];
    const pattern = new RegExp(phrase.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&'), 'iu');
    const candidates = this.candidateClauses(filters);
    // Restrict the prefilter to ASCII trigrams. JavaScript's Unicode case folding
    // also matches long s and Kelvin sign against ASCII s and k, respectively.
    const grams = [
      ...new Set(
        Array.from(phrase.matchAll(/(?=([A-JL-RT-Za-jl-rt-z0-9]{3}))/gu), (match) =>
          match[1]?.toLowerCase(),
        ).filter((gram): gram is string => gram !== undefined),
      ),
    ];
    const prefilter = [...new Set([...grams.slice(0, 3), ...grams.slice(-3)])]
      .map((gram) => `"${gram}"`)
      .join(' AND ');
    const phraseFilter = prefilter
      ? `AND r.id IN (
      SELECT d.revision_id FROM memory_phrase_fts f
      JOIN memory_phrase_documents d ON d.id = f.rowid WHERE memory_phrase_fts MATCH ?
    )`
      : '';
    const rows = this.prepare(
      `SELECT m.id AS memory_id, r.id AS revision_id, r.content_json, r.searchable_text
         FROM memories m JOIN memory_revisions r ON r.memory_id = m.id
         WHERE ${candidates.sql} ${phraseFilter} ORDER BY r.recorded_at DESC, r.id`,
    ).iterate(...candidates.parameters, ...(prefilter ? [prefilter] : []));
    const matches: RankedSegment[] = [];
    for (const raw of rows) {
      const row = raw as Row;
      if (!pattern.test(String(row.searchable_text))) continue;
      for (const field of flatten(parseJsonValue(String(row.content_json)))) {
        const index = field.text.search(pattern);
        if (index < 0) continue;
        matches.push({
          segmentId: `${String(row.revision_id)}:${field.path}`,
          memoryId: String(row.memory_id),
          revisionId: String(row.revision_id),
          path: field.path,
          text: field.text.slice(Math.max(0, index - 180), index + Math.max(phrase.length, 450)),
          rankValue: matches.length,
        });
        break;
      }
      if (matches.length >= limit) break;
    }
    return matches;
  }

  public semanticCandidates(
    vector: ArrayLike<number>,
    filters: CandidateFilters,
    limit: number,
    modelProfileId: string,
  ): RankedSegment[] {
    if (!this.vectorAvailable) return [];
    const vectorBlob = float32Buffer(vector);
    if (filters.atTime || (filters.tags?.length ?? 0) > 0) {
      const candidates = this.candidateClauses(filters);
      const table = filters.atTime ? 'memory_vectors' : 'memory_current_vectors';
      return this.allRows(
        `SELECT segment.id AS segment_id,
                segment.memory_id,
                segment.revision_id,
                segment.text,
                segment.path,
                vec_distance_L2(vector.embedding, ?) AS rank_value
         FROM ${table} vector
         JOIN memory_segments segment ON segment.id = vector.segment_id
         JOIN memories m ON m.id = segment.memory_id
         JOIN memory_revisions r ON r.id = segment.revision_id
         WHERE vector.model_profile_id = ? AND ${candidates.sql}
         ORDER BY rank_value
         LIMIT ?`,
        vectorBlob,
        modelProfileId,
        ...candidates.parameters,
        limit,
      ).map((row) => ({
        segmentId: String(row.segment_id),
        memoryId: String(row.memory_id),
        revisionId: String(row.revision_id),
        text: String(row.text),
        path: String(row.path),
        rankValue: Number(row.rank_value),
      }));
    }

    const states = filters.states && filters.states.length > 0 ? filters.states : ['active'];
    const validityPoint = filters.validAt ?? now();
    const metadataClauses = [
      'embedding MATCH ?',
      'k = ?',
      'model_profile_id = ?',
      "space_state = 'active'",
      `memory_state IN (${states.map(() => '?').join(',')})`,
      'valid_from <= ?',
      'valid_to > ?',
      'expires_at > ?',
    ];
    const metadataParameters: SQLInputValue[] = [
      modelProfileId,
      ...states,
      validityPoint,
      validityPoint,
      now(),
    ];
    if (filters.spaceIds !== undefined) {
      if (filters.spaceIds.length === 0) return [];
      metadataClauses.push(`space_id IN (${filters.spaceIds.map(() => '?').join(',')})`);
      metadataParameters.push(...filters.spaceIds);
    }
    if (filters.kinds && filters.kinds.length > 0) {
      metadataClauses.push(`kind IN (${filters.kinds.map(() => '?').join(',')})`);
      metadataParameters.push(...filters.kinds);
    }
    if (filters.minConfidence !== undefined) {
      metadataClauses.push('confidence >= ?');
      metadataParameters.push(filters.minConfidence);
    }
    if (filters.minSalience !== undefined) {
      metadataClauses.push('salience >= ?');
      metadataParameters.push(filters.minSalience);
    }

    let candidateK = Math.min(Math.max(CURRENT_VECTOR_INITIAL_K, limit * 5), CURRENT_VECTOR_MAX_K);
    let nearest: Row[] = [];
    let eligible: RankedSegment[] = [];
    while (true) {
      nearest = this.allRows(
        `SELECT segment_id, distance AS rank_value
         FROM memory_current_vectors
         WHERE ${metadataClauses.join(' AND ')}
         ORDER BY distance`,
        vectorBlob,
        BigInt(candidateK),
        ...metadataParameters,
      );
      if (nearest.length === 0) return [];
      const ids = nearest.map((row) => String(row.segment_id));
      const distance = new Map(
        ids.map((id, index) => [id, Number(nearest[index]?.rank_value ?? 0)]),
      );
      const candidates = this.candidateClauses(filters);
      const rows = this.allRows(
        `SELECT segment.id AS segment_id,
                segment.memory_id,
                segment.revision_id,
                segment.text,
                segment.path
         FROM memory_segments segment
         JOIN memories m ON m.id = segment.memory_id
         JOIN memory_revisions r ON r.id = segment.revision_id
         WHERE segment.id IN (${ids.map(() => '?').join(',')}) AND ${candidates.sql}`,
        ...ids,
        ...candidates.parameters,
      );
      eligible = rows
        .map((row) => ({
          segmentId: String(row.segment_id),
          memoryId: String(row.memory_id),
          revisionId: String(row.revision_id),
          text: String(row.text),
          path: String(row.path),
          rankValue: distance.get(String(row.segment_id)) ?? Number.POSITIVE_INFINITY,
        }))
        .sort((left, right) => left.rankValue - right.rankValue)
        .slice(0, limit);
      if (
        eligible.length >= limit ||
        nearest.length < candidateK ||
        candidateK >= CURRENT_VECTOR_MAX_K
      ) {
        return eligible;
      }
      candidateK = Math.min(candidateK * 2, CURRENT_VECTOR_MAX_K);
    }
  }

  private mergeResult(operationId: string): MemoryMergeResult {
    const operation = this.requireRow(
      'SELECT * FROM memory_merge_operations WHERE id = ?',
      operationId,
    );
    const mergedMemoryIds = this.allRows(
      `SELECT duplicate_memory_id FROM memory_merge_members
       WHERE operation_id = ? ORDER BY duplicate_memory_id`,
      operationId,
    ).map((row) => String(row.duplicate_memory_id));
    const redirectedMemoryIds = this.allRows(
      `SELECT source_memory_id FROM memory_redirect_events
       WHERE operation_id = ? ORDER BY source_memory_id`,
      operationId,
    ).map((row) => String(row.source_memory_id));
    return {
      operationId,
      canonicalMemory: this.getMemory(String(operation.canonical_memory_id)),
      mergedMemoryIds,
      redirectedMemoryIds,
      actorId: optionalString(operation.actor_id),
      reason: optionalString(operation.reason),
      createdAt: String(operation.created_at),
    };
  }

  public mergeMemories(input: MemoryMergeInput): MemoryMergeResult {
    if (input.duplicates.length === 0) throw new Error('At least one duplicate memory is required');
    const actorId = input.actorId?.trim() || null;
    const reason = input.reason?.trim() || null;
    const idempotencyKey = input.idempotencyKey?.trim() || null;
    const metadata = input.metadata ?? {};
    const duplicateRevisions = new Map<string, string>();
    for (const duplicate of input.duplicates) {
      const existingRevision = duplicateRevisions.get(duplicate.memoryId);
      if (existingRevision && existingRevision !== duplicate.expectedRevisionId) {
        throw new Error(
          `Duplicate memory has conflicting expected revisions: ${duplicate.memoryId}`,
        );
      }
      duplicateRevisions.set(duplicate.memoryId, duplicate.expectedRevisionId);
    }
    const duplicates = [...duplicateRevisions]
      .map(([memoryId, expectedRevisionId]) => ({ memoryId, expectedRevisionId }))
      .sort((left, right) => left.memoryId.localeCompare(right.memoryId));
    const canonicalRequest = {
      actorId,
      canonicalMemoryId: input.canonicalMemoryId,
      duplicates,
      expectedCanonicalRevisionId: input.expectedCanonicalRevisionId,
      metadata,
      reason,
    };
    const requestHash = createHash('sha256')
      .update(stableStringify(canonicalRequest), 'utf8')
      .digest('hex');

    const operationId = transaction(this.database, (): string => {
      if (idempotencyKey) {
        const existing = this.getRow(
          `SELECT id, request_hash FROM memory_merge_operations
           WHERE canonical_memory_id = ? AND idempotency_key = ?`,
          input.canonicalMemoryId,
          idempotencyKey,
        );
        if (existing) {
          if (String(existing.request_hash) !== requestHash) {
            throw new Error(`Memory merge idempotency conflict for key: ${idempotencyKey}`);
          }
          return String(existing.id);
        }
      }

      const canonical = this.getRow('SELECT * FROM memories WHERE id = ?', input.canonicalMemoryId);
      if (!canonical) throw new Error(`Memory not found: ${input.canonicalMemoryId}`);
      if (canonical.state !== 'active') throw new Error('Canonical memory must be active');
      if (String(canonical.current_revision_id) !== input.expectedCanonicalRevisionId) {
        throw new Error(
          `Revision conflict: expected ${input.expectedCanonicalRevisionId}, current is ${String(canonical.current_revision_id)}`,
        );
      }
      const canonicalRedirect = this.redirectTarget(input.canonicalMemoryId);
      if (canonicalRedirect) {
        throw new Error(
          `Canonical memory is already merged; use canonical memory ${canonicalRedirect}`,
        );
      }

      const duplicateRows = new Map<string, Row>();
      for (const duplicate of duplicates) {
        if (duplicate.memoryId === input.canonicalMemoryId) {
          throw new Error('A canonical memory cannot be merged into itself');
        }
        const memory = this.getRow('SELECT * FROM memories WHERE id = ?', duplicate.memoryId);
        if (!memory) throw new Error(`Memory not found: ${duplicate.memoryId}`);
        if (String(memory.space_id) !== String(canonical.space_id)) {
          throw new Error('Merged memories must belong to the same space');
        }
        if (String(memory.current_revision_id) !== duplicate.expectedRevisionId) {
          throw new Error(
            `Revision conflict for ${duplicate.memoryId}: expected ${duplicate.expectedRevisionId}, current is ${String(memory.current_revision_id)}`,
          );
        }
        const existingRedirect = this.redirectTarget(duplicate.memoryId);
        if (existingRedirect) {
          throw new Error(
            `Memory ${duplicate.memoryId} is already merged into ${existingRedirect}`,
          );
        }
        duplicateRows.set(duplicate.memoryId, memory);
      }

      const duplicateIds = [...duplicateRows.keys()];
      const duplicatePlaceholders = duplicateIds.map(() => '?').join(',');
      const inheritedSourceIds =
        duplicateIds.length === 0
          ? []
          : this.allRows(
              `SELECT redirect.source_memory_id
               FROM memory_redirect_events redirect
               WHERE redirect.canonical_memory_id IN (${duplicatePlaceholders})
                 AND NOT EXISTS (
                   SELECT 1 FROM memory_redirect_events newer
                   WHERE newer.source_memory_id = redirect.source_memory_id
                     AND (
                       newer.created_at > redirect.created_at
                       OR (newer.created_at = redirect.created_at AND newer.id > redirect.id)
                     )
                 )
               ORDER BY redirect.source_memory_id`,
              ...duplicateIds,
            ).map((row) => String(row.source_memory_id));

      const latestState = this.getRow(
        `SELECT MAX(recorded_at) AS recorded_at FROM memory_state_events
         WHERE memory_id IN (${duplicatePlaceholders})`,
        ...duplicateIds,
      );
      const previousTimestamp = latestState?.recorded_at
        ? Date.parse(String(latestState.recorded_at))
        : 0;
      const timestamp = new Date(Math.max(Date.now(), previousTimestamp + 1)).toISOString();
      const operationId = randomUUID();
      this.database
        .prepare(
          `INSERT INTO memory_merge_operations(
             id, space_id, canonical_memory_id, canonical_revision_id, actor_id, reason,
             metadata_json, idempotency_key, request_hash, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          operationId,
          String(canonical.space_id),
          input.canonicalMemoryId,
          input.expectedCanonicalRevisionId,
          actorId,
          reason,
          stableStringify(metadata),
          idempotencyKey,
          requestHash,
          timestamp,
        );
      const insertMember = this.prepare(
        `INSERT INTO memory_merge_members(
           operation_id, duplicate_memory_id, duplicate_revision_id
         ) VALUES (?, ?, ?)`,
      );
      const insertRedirect = this.prepare(
        `INSERT INTO memory_redirect_events(
           id, source_memory_id, canonical_memory_id, operation_id, direct, created_at
         ) VALUES (?, ?, ?, ?, ?, ?)`,
      );
      const archive = this.prepare(
        `UPDATE memories SET state = 'archived', updated_at = ?
         WHERE id = ? AND state = 'active' AND current_revision_id = ?`,
      );
      const insertStateEvent = this.prepare(
        `INSERT INTO memory_state_events(id, memory_id, event_number, state, recorded_at)
         SELECT ?, ?, COALESCE(MAX(event_number), 0) + 1, 'archived', ?
         FROM memory_state_events WHERE memory_id = ?`,
      );

      for (const duplicate of duplicates) {
        insertMember.run(operationId, duplicate.memoryId, duplicate.expectedRevisionId);
        insertRedirect.run(
          randomUUID(),
          duplicate.memoryId,
          input.canonicalMemoryId,
          operationId,
          1,
          timestamp,
        );
        const memory = duplicateRows.get(duplicate.memoryId);
        if (memory?.state === 'active') {
          const archived = archive.run(timestamp, duplicate.memoryId, duplicate.expectedRevisionId);
          if (archived.changes !== 1) {
            throw new Error(`Memory changed concurrently during merge: ${duplicate.memoryId}`);
          }
          insertStateEvent.run(randomUUID(), duplicate.memoryId, timestamp, duplicate.memoryId);
        }
        this.updateCurrentVectorState('memory', duplicate.memoryId);
      }
      for (const sourceMemoryId of inheritedSourceIds) {
        insertRedirect.run(
          randomUUID(),
          sourceMemoryId,
          input.canonicalMemoryId,
          operationId,
          0,
          timestamp,
        );
      }
      return operationId;
    });

    return this.mergeResult(operationId);
  }

  public createLink(input: {
    fromMemoryId: string;
    toMemoryId: string;
    relation: string;
    metadata?: JsonObject;
    validFrom?: string;
    validTo?: string;
  }): MemoryLink {
    const from = this.getMemory(input.fromMemoryId);
    const to = this.getMemory(input.toMemoryId);
    if (from.state === 'deleted' || to.state === 'deleted') {
      throw new Error('Deleted memories cannot be linked');
    }
    assertTemporalRange(input.validFrom, input.validTo);
    const relation = input.relation.trim();
    if (!relation) throw new Error('relation must contain non-whitespace text');
    if (relation.toLocaleLowerCase() === 'merged-into') {
      throw new Error('The merged-into relationship is reserved; use memory_merge');
    }
    const metadata = input.metadata ?? {};
    const metadataJson = stableStringify(metadata);
    const validFrom = input.validFrom ?? null;
    const validTo = input.validTo ?? null;
    return transaction(this.database, (): MemoryLink => {
      const existing = this.getRow(
        `SELECT * FROM memory_links
         WHERE from_space_id = ? AND to_space_id = ?
           AND from_memory_id = ? AND to_memory_id = ?
           AND relation = ? COLLATE NOCASE AND metadata_json = ?
           AND valid_from IS ? AND valid_to IS ? AND deleted_at IS NULL
         ORDER BY created_at, id LIMIT 1`,
        from.spaceId,
        to.spaceId,
        from.id,
        to.id,
        relation,
        metadataJson,
        validFrom,
        validTo,
      );
      if (existing) return this.linkFromRow(existing);
      const link: MemoryLink = {
        id: randomUUID(),
        spaceId: from.spaceId,
        fromMemoryId: from.id,
        toMemoryId: to.id,
        relation,
        metadata,
        validFrom,
        validTo,
        createdAt: now(),
        deletedAt: null,
      };
      this.database
        .prepare(
          `INSERT INTO memory_links(
            id, space_id, from_space_id, to_space_id, from_memory_id, to_memory_id,
            relation, metadata_json, valid_from, valid_to, created_at, deleted_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`,
        )
        .run(
          link.id,
          link.spaceId,
          from.spaceId,
          to.spaceId,
          link.fromMemoryId,
          link.toMemoryId,
          link.relation,
          metadataJson,
          link.validFrom,
          link.validTo,
          link.createdAt,
        );
      return link;
    });
  }

  private linkFromRow(row: Row): MemoryLink {
    return {
      id: String(row.id),
      spaceId: String(row.space_id),
      fromMemoryId: String(row.from_memory_id),
      toMemoryId: String(row.to_memory_id),
      relation: String(row.relation),
      metadata: parseObject(row.metadata_json),
      validFrom: optionalString(row.valid_from),
      validTo: optionalString(row.valid_to),
      createdAt: String(row.created_at),
      deletedAt: optionalString(row.deleted_at),
    };
  }

  public unlink(linkId: string): MemoryLink {
    const existing = this.getRow('SELECT * FROM memory_links WHERE id = ?', linkId);
    if (!existing) {
      if (this.getRow('SELECT 1 FROM memory_redirect_events WHERE id = ?', linkId)) {
        throw new Error('Merge redirects cannot be unlinked');
      }
      throw new Error(`Link not found: ${linkId}`);
    }
    this.assertSpace(String(existing.from_space_id));
    if (String(existing.to_space_id) !== String(existing.from_space_id)) {
      this.assertSpace(String(existing.to_space_id));
    }
    if (existing.deleted_at !== null) return this.linkFromRow(existing);
    this.database
      .prepare('UPDATE memory_links SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL')
      .run(now(), linkId);
    const row = this.requireRow('SELECT * FROM memory_links WHERE id = ?', linkId);
    return this.linkFromRow(row);
  }

  public linksFor(
    memoryId: string,
    atTime = now(),
    limit = 100,
    readableSpaceIds?: string[],
  ): MemoryLink[] {
    const boundedLimit = Math.max(1, Math.min(limit, 1_000));
    return (
      this.linksForMany(
        [memoryId],
        {
          atTime,
          relations: [],
          direction: 'both',
          ...(readableSpaceIds !== undefined ? { readableSpaceIds } : {}),
        },
        boundedLimit,
      ).linksByMemoryId.get(memoryId) ?? []
    ).slice(0, boundedLimit);
  }

  private redirectLinksForMany(
    memoryIds: string[],
    options: {
      atTime: string;
      relations: string[];
      direction: MemoryLinkDirection;
      readableSpaceIds?: string[];
    },
    maxRows?: number,
  ): MemoryLink[] {
    if (memoryIds.length === 0) return [];
    if (
      options.relations.length > 0 &&
      !options.relations.some((relation) => relation.toLocaleLowerCase() === 'merged-into')
    ) {
      return [];
    }
    const placeholders = memoryIds.map(() => '?').join(',');
    const endpointClause =
      options.direction === 'outgoing'
        ? `redirect.source_memory_id IN (${placeholders})`
        : options.direction === 'incoming'
          ? `redirect.canonical_memory_id IN (${placeholders})`
          : `(redirect.source_memory_id IN (${placeholders})
             OR redirect.canonical_memory_id IN (${placeholders}))`;
    const endpointParameters =
      options.direction === 'both' ? [...memoryIds, ...memoryIds] : memoryIds;
    const readableSpaceClause =
      options.readableSpaceIds === undefined
        ? ''
        : `AND source.space_id IN (${options.readableSpaceIds.map(() => '?').join(',')})`;
    return this.allRows(
      `SELECT redirect.*, source.space_id,
              operation.actor_id AS merge_actor_id,
              operation.reason AS merge_reason,
              operation.metadata_json AS merge_metadata_json
       FROM memory_redirect_events redirect
       JOIN memories source ON source.id = redirect.source_memory_id
       JOIN spaces source_space ON source_space.id = source.space_id AND source_space.deleted_at IS NULL
       JOIN memory_merge_operations operation ON operation.id = redirect.operation_id
       WHERE ${endpointClause}
         ${readableSpaceClause}
         AND redirect.created_at <= ?
         AND NOT EXISTS (
           SELECT 1 FROM memory_redirect_events newer
           WHERE newer.source_memory_id = redirect.source_memory_id
             AND newer.created_at <= ?
             AND (
               newer.created_at > redirect.created_at
               OR (newer.created_at = redirect.created_at AND newer.id > redirect.id)
             )
         )
       ORDER BY redirect.created_at, redirect.id
       ${maxRows === undefined ? '' : 'LIMIT ?'}`,
      ...endpointParameters,
      ...(options.readableSpaceIds ?? []),
      options.atTime,
      options.atTime,
      ...(maxRows === undefined ? [] : [maxRows]),
    ).map((row) => {
      const metadata: JsonObject = {
        mergeOperationId: String(row.operation_id),
        direct: Number(row.direct) === 1,
      };
      const actorId = optionalString(row.merge_actor_id);
      const reason = optionalString(row.merge_reason);
      const operationMetadata = parseObject(row.merge_metadata_json);
      if (actorId) metadata.actorId = actorId;
      if (reason) metadata.reason = reason;
      if (Object.keys(operationMetadata).length > 0) metadata.operationMetadata = operationMetadata;
      return {
        id: String(row.id),
        spaceId: String(row.space_id),
        fromMemoryId: String(row.source_memory_id),
        toMemoryId: String(row.canonical_memory_id),
        relation: 'merged-into',
        metadata,
        validFrom: null,
        validTo: null,
        createdAt: String(row.created_at),
        deletedAt: null,
      };
    });
  }

  private linksForMany(
    memoryIds: string[],
    options: {
      atTime: string;
      relations: string[];
      direction: MemoryLinkDirection;
      readableSpaceIds?: string[];
    },
    maxRows: number,
  ): { linksByMemoryId: Map<string, MemoryLink[]>; truncated: boolean } {
    const linksByMemoryId = new Map<string, MemoryLink[]>(
      memoryIds.map((memoryId) => [memoryId, []]),
    );
    if (memoryIds.length === 0 || options.readableSpaceIds?.length === 0) {
      return { linksByMemoryId, truncated: false };
    }
    const boundedMaxRows = Math.max(1, Math.min(maxRows, 20_000));
    const placeholders = memoryIds.map(() => '?').join(',');
    const readablePlaceholders = options.readableSpaceIds?.map(() => '?').join(',');
    const readableFrom = readablePlaceholders
      ? ` AND from_memory.space_id IN (${readablePlaceholders})`
      : '';
    const readableTo = readablePlaceholders
      ? ` AND to_memory.space_id IN (${readablePlaceholders})`
      : '';
    const endpointClause =
      options.direction === 'outgoing'
        ? `link.from_memory_id IN (${placeholders})${readableTo}`
        : options.direction === 'incoming'
          ? `link.to_memory_id IN (${placeholders})${readableFrom}`
          : `((link.from_memory_id IN (${placeholders})${readableTo})
             OR (link.to_memory_id IN (${placeholders})${readableFrom}))`;
    const endpointParameters =
      options.direction === 'both'
        ? [
            ...memoryIds,
            ...(options.readableSpaceIds ?? []),
            ...memoryIds,
            ...(options.readableSpaceIds ?? []),
          ]
        : [...memoryIds, ...(options.readableSpaceIds ?? [])];
    const relationClause =
      options.relations.length > 0
        ? `AND link.relation COLLATE NOCASE IN (${options.relations.map(() => '?').join(',')})`
        : '';
    const rows = this.allRows(
      `SELECT link.*
       FROM memory_links link
       JOIN memories from_memory ON from_memory.id = link.from_memory_id
       JOIN memories to_memory ON to_memory.id = link.to_memory_id
       JOIN spaces from_space ON from_space.id = from_memory.space_id AND from_space.deleted_at IS NULL
       JOIN spaces to_space ON to_space.id = to_memory.space_id AND to_space.deleted_at IS NULL
       WHERE ${endpointClause}
         AND link.created_at <= ?
         AND (link.deleted_at IS NULL OR link.deleted_at > ?)
         AND (link.valid_from IS NULL OR link.valid_from <= ?)
         AND (link.valid_to IS NULL OR link.valid_to > ?)
         ${relationClause}
       ORDER BY link.created_at, link.id
       LIMIT ?`,
      ...endpointParameters,
      options.atTime,
      options.atTime,
      options.atTime,
      options.atTime,
      ...options.relations,
      boundedMaxRows + 1,
    );
    const redirects = this.redirectLinksForMany(memoryIds, options, boundedMaxRows + 1);
    const links = rows.map((row) => this.linkFromRow(row));
    links.push(...redirects);
    links.sort(
      (left, right) =>
        left.createdAt.localeCompare(right.createdAt) || left.id.localeCompare(right.id),
    );
    const truncated =
      rows.length > boundedMaxRows ||
      redirects.length > boundedMaxRows ||
      links.length > boundedMaxRows;
    for (const link of links.slice(0, boundedMaxRows)) {
      if (options.direction !== 'incoming' && linksByMemoryId.has(link.fromMemoryId)) {
        linksByMemoryId.get(link.fromMemoryId)?.push(link);
      }
      if (
        options.direction !== 'outgoing' &&
        link.toMemoryId !== link.fromMemoryId &&
        linksByMemoryId.has(link.toMemoryId)
      ) {
        linksByMemoryId.get(link.toMemoryId)?.push(link);
      }
    }
    return { linksByMemoryId, truncated };
  }

  public traverseCandidates(options: {
    memoryId: string;
    maxDepth: number;
    atTime: string;
    relations: string[];
    direction: MemoryLinkDirection;
    maxResults: number;
    readableSpaceIds?: string[];
  }): { items: MemoryTraversalEntry[]; truncated: boolean } {
    this.getMemory(options.memoryId, { atTime: options.atTime });
    const discoveries: Array<{
      memoryId: string;
      depth: number;
      via: MemoryLink | null;
      path: MemoryTraversalPathStep[];
    }> = [{ memoryId: options.memoryId, depth: 0, via: null, path: [] }];
    const paths = new Map<string, MemoryTraversalPathStep[]>([[options.memoryId, []]]);
    const visited = new Set([options.memoryId]);
    let frontier = [options.memoryId];
    const targetCount = Math.max(1, options.maxResults) + 1;
    let stoppedAtLimit = false;

    traversal: for (let depth = 1; depth <= options.maxDepth; depth += 1) {
      const next: string[] = [];
      const remaining = Math.max(1, targetCount - discoveries.length);
      const edgeBudget = Math.min(Math.max(remaining * 4, 100), 20_000);
      const linkPage = this.linksForMany(frontier, options, edgeBudget);
      for (const sourceId of frontier) {
        for (const link of linkPage.linksByMemoryId.get(sourceId) ?? []) {
          const outgoing = link.fromMemoryId === sourceId;
          const adjacent = outgoing ? link.toMemoryId : link.fromMemoryId;
          if (visited.has(adjacent)) continue;
          visited.add(adjacent);
          next.push(adjacent);
          const step: MemoryTraversalPathStep = {
            link,
            direction: outgoing ? 'outgoing' : 'incoming',
          };
          const path = [...(paths.get(sourceId) ?? []), step];
          paths.set(adjacent, path);
          discoveries.push({ memoryId: adjacent, depth, via: link, path });
          if (discoveries.length >= targetCount) {
            stoppedAtLimit = true;
            break traversal;
          }
        }
      }
      if (linkPage.truncated) {
        stoppedAtLimit = true;
        break;
      }
      frontier = next;
      if (frontier.length === 0) break;
    }

    const selected = discoveries.slice(0, options.maxResults);
    const records = this.getMemoriesByIdsAtTime(
      selected.map((entry) => entry.memoryId),
      options.atTime,
    );
    return {
      items: selected.flatMap((entry) => {
        const memory = records.get(entry.memoryId);
        return memory ? [{ memory, depth: entry.depth, via: entry.via, path: entry.path }] : [];
      }),
      truncated: stoppedAtLimit,
    };
  }

  public recordFeedback(input: MemoryFeedbackInput): MemoryFeedback {
    const scope = feedbackScopeSchema.parse(input.scope);
    const actorType = feedbackActorTypeSchema.parse(input.actorType);
    if (scope === 'content') {
      contentFeedbackSignalSchema.parse(input.signal);
      if (input.query !== undefined) throw new Error('Content feedback must not include query');
    } else {
      retrievalFeedbackSignalSchema.parse(input.signal);
      if (!input.revisionId) throw new Error('Retrieval feedback requires revisionId');
      if (!input.query?.trim()) throw new Error('Retrieval feedback requires query');
    }
    if (input.actorId !== undefined && !input.actorId.trim()) {
      throw new Error('actorId must contain non-whitespace text');
    }
    if (input.idempotencyKey !== undefined && !input.idempotencyKey.trim()) {
      throw new Error('idempotencyKey must contain non-whitespace text');
    }
    const actorId = input.actorId?.trim() || null;
    const query = scope === 'retrieval' ? (input.query?.trim() ?? null) : null;
    const note = input.note?.trim() || null;
    const metadata = input.metadata ?? {};
    const idempotencyKey = input.idempotencyKey?.trim() || null;

    return transaction(this.database, (): MemoryFeedback => {
      const existing = idempotencyKey
        ? this.getRow(
            'SELECT * FROM memory_feedback WHERE memory_id = ? AND idempotency_key = ?',
            input.memoryId,
            idempotencyKey,
          )
        : undefined;
      const memory = this.getRow(
        'SELECT current_revision_id FROM memories WHERE id = ?',
        input.memoryId,
      );
      if (!memory) throw new Error(`Memory not found: ${input.memoryId}`);
      const existingRevisionId = existing ? optionalString(existing.revision_id) : null;
      const revisionId =
        input.revisionId ?? existingRevisionId ?? String(memory.current_revision_id);
      if (
        !this.getRow(
          'SELECT 1 FROM memory_revisions WHERE id = ? AND memory_id = ?',
          revisionId,
          input.memoryId,
        )
      ) {
        throw new Error(`Revision ${revisionId} does not belong to memory ${input.memoryId}`);
      }
      const canonicalRequest = {
        actorId,
        actorType,
        memoryId: input.memoryId,
        metadata,
        note,
        query,
        revisionId,
        scope,
        signal: input.signal,
      };
      const requestHash = createHash('sha256')
        .update(stableStringify(canonicalRequest), 'utf8')
        .digest('hex');
      if (existing) {
        if (optionalString(existing.request_hash) !== requestHash) {
          throw new Error(`Feedback idempotency conflict for key: ${idempotencyKey}`);
        }
        return this.feedbackFromRow(existing);
      }

      const id = randomUUID();
      const createdAt = now();
      this.database
        .prepare(
          `INSERT INTO memory_feedback(
             id, memory_id, revision_id, scope, signal, value, actor_type, actor_id, query,
             note, metadata_json, idempotency_key, request_hash, created_at
           ) VALUES (?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          id,
          input.memoryId,
          revisionId,
          scope,
          input.signal,
          actorType,
          actorId,
          query,
          note,
          stableStringify(metadata),
          idempotencyKey,
          requestHash,
          createdAt,
        );
      return this.feedbackFromRow(
        this.requireRow('SELECT * FROM memory_feedback WHERE id = ?', id),
      );
    });
  }

  public listFeedback(filters: MemoryFeedbackListFilters): MemoryFeedbackListPage {
    if (!this.getRow('SELECT 1 FROM memories WHERE id = ?', filters.memoryId)) {
      throw new Error(`Memory not found: ${filters.memoryId}`);
    }
    if (
      filters.revisionId &&
      !this.getRow(
        'SELECT 1 FROM memory_revisions WHERE id = ? AND memory_id = ?',
        filters.revisionId,
        filters.memoryId,
      )
    ) {
      throw new Error(
        `Revision ${filters.revisionId} does not belong to memory ${filters.memoryId}`,
      );
    }
    const clauses = ['memory_id = ?'];
    const parameters: SQLInputValue[] = [filters.memoryId];
    if (filters.revisionId) {
      clauses.push('revision_id = ?');
      parameters.push(filters.revisionId);
    }
    if (filters.scope) {
      clauses.push('scope = ?');
      parameters.push(filters.scope);
    }
    if (filters.atTime) {
      clauses.push('created_at <= ?');
      parameters.push(filters.atTime);
    }
    if (filters.cursor) {
      const cursor = decodeFeedbackCursor(filters.cursor);
      clauses.push('(created_at < ? OR (created_at = ? AND id < ?))');
      parameters.push(cursor.createdAt, cursor.createdAt, cursor.id);
    }
    const limit = Math.min(filters.limit ?? 20, 100);
    parameters.push(limit + 1);
    const rows = this.allRows(
      `SELECT * FROM memory_feedback WHERE ${clauses.join(' AND ')}
       ORDER BY created_at DESC, id DESC LIMIT ?`,
      ...parameters,
    );
    const hasMore = rows.length > limit;
    const pageRows = rows.slice(0, limit);
    const last = pageRows.at(-1);
    return {
      items: pageRows.map((row) => this.feedbackFromRow(row)),
      nextCursor:
        hasMore && last ? encodeFeedbackCursor(String(last.created_at), String(last.id)) : null,
    };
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
    const counts = this.requireRow(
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
    const spaceCount = this.requireRow(
      `SELECT COUNT(*) AS count FROM spaces${scopedWhere('id')}`,
      ...scopedParameters,
    );
    const revisionCount = this.requireRow(
      `SELECT COUNT(*) AS count
       FROM memory_revisions revision
       JOIN memories memory ON memory.id = revision.memory_id${scopedWhere('memory.space_id')}`,
      ...scopedParameters,
    );
    const segmentCount = this.requireRow(
      `SELECT COUNT(*) AS count FROM memory_segments${scopedWhere('space_id')}`,
      ...scopedParameters,
    );
    const modelProfileCount = this.requireRow('SELECT COUNT(*) AS count FROM model_profiles');
    const stateEventCount = this.requireRow(
      `SELECT COUNT(*) AS count
       FROM memory_state_events event
       JOIN memories memory ON memory.id = event.memory_id${scopedWhere('memory.space_id')}`,
      ...scopedParameters,
    );
    const jobs = this.requireRow(
      `SELECT COUNT(*) FILTER (WHERE job.status = 'pending') AS pending,
              COUNT(*) FILTER (WHERE job.status = 'running') AS running
       FROM index_jobs job
       JOIN memory_revisions revision ON revision.id = job.revision_id
       JOIN memories memory ON memory.id = revision.memory_id
       WHERE job.status IN ('pending', 'running')${scopedAnd('memory.space_id')}`,
      ...scopedParameters,
    );
    const logicalKeyCount = this.requireRow(
      `SELECT COUNT(*) AS count FROM memories
       WHERE logical_key IS NOT NULL${scopedAnd('space_id')}`,
      ...scopedParameters,
    );
    const mergeOperationCount = this.requireRow(
      `SELECT COUNT(*) AS count FROM memory_merge_operations${scopedWhere('space_id')}`,
      ...scopedParameters,
    );
    const redirectCounts = this.requireRow(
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
    this.requireRow('SELECT 1 AS ok');
    const reasons: string[] = [];
    if (modelsEnabled && !this.vectorAvailable)
      reasons.push('semantic vector extension unavailable');
    if (modelsEnabled && this.vectorAvailable) {
      const generation = this.embeddingGenerationProgress(profile);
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
    return Number(this.requireRow('SELECT COUNT(*) AS count FROM memory_revisions').count);
  }

  public embeddingGenerationProgress(
    profile: EmbeddingIndexProfile,
  ): EmbeddingGenerationProgress | null {
    const id = embeddingProfileId(profile);
    const generation = this.getRow(
      'SELECT status, is_current FROM embedding_index_generations WHERE id = ?',
      id,
    );
    if (!generation) return null;
    const counts = this.requireRow(
      `SELECT COUNT(*) AS total,
              SUM(CASE WHEN status = 'complete' THEN 1 ELSE 0 END) AS completed,
              SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
              SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running,
              SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed
       FROM index_jobs WHERE embedding_generation_id = ?`,
      id,
    );
    const status = String(generation.status) as EmbeddingGenerationProgress['status'];
    return {
      id,
      status,
      isCurrent: Number(generation.is_current) === 1,
      total: Number(counts.total),
      completed: Number(counts.completed ?? 0),
      pending: Number(counts.pending ?? 0),
      running: Number(counts.running ?? 0),
      failed: Number(counts.failed ?? 0),
      requiresRebuild: status !== 'complete',
    };
  }

  public prepareEmbeddingGeneration(profile: EmbeddingIndexProfile): EmbeddingGenerationProgress {
    if (!this.vectorAvailable) {
      throw new Error('sqlite-vec is unavailable; the semantic index cannot be rebuilt');
    }
    const id = embeddingProfileId(profile);
    const existing = this.getRow(
      `SELECT status, revision_cutoff, vectors_reset_at, is_current
       FROM embedding_index_generations WHERE id = ?`,
      id,
    );
    if (existing?.status === 'complete' && Number(existing.is_current) === 1) {
      const progress = this.embeddingGenerationProgress(profile);
      if (!progress) throw new Error('Embedding generation disappeared while being inspected');
      return progress;
    }

    const timestamp = now();
    // A previous upgrader may have died while we waited for the embedding lock.
    this.recoverExpiredIndexJobs();
    const resumesCurrentGeneration = existing != null && Number(existing.is_current) === 1;
    const cutoff = resumesCurrentGeneration ? String(existing.revision_cutoff) : timestamp;
    transaction(this.database, () => {
      if (!existing) {
        this.database
          .prepare(
            `INSERT INTO embedding_index_generations(
               id, provider, model, model_revision, dimensions, instruction_hash,
               status, revision_cutoff, created_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)`,
          )
          .run(
            id,
            profile.provider,
            profile.model,
            profile.modelRevision,
            profile.dimensions,
            profile.instructionHash,
            cutoff,
            timestamp,
            timestamp,
          );
      }

      if (!resumesCurrentGeneration && existing) {
        this.prepare('DELETE FROM index_jobs WHERE embedding_generation_id = ?').run(id);
        this.database
          .prepare(
            `UPDATE embedding_index_generations
             SET status = 'pending', revision_cutoff = ?, vectors_reset_at = NULL,
                 completed_at = NULL, error = NULL, updated_at = ?
             WHERE id = ?`,
          )
          .run(cutoff, timestamp, id);
      }

      this.database
        .prepare(
          `UPDATE embedding_index_generations
           SET status = CASE WHEN status = 'complete' THEN status ELSE 'failed' END,
               is_current = 0,
               error = CASE
                 WHEN status = 'complete' THEN error
                 ELSE 'Superseded by a newer embedding profile'
               END,
               updated_at = ?
           WHERE id != ?`,
        )
        .run(timestamp, id);
      this.database
        .prepare('UPDATE embedding_index_generations SET is_current = 1 WHERE id = ?')
        .run(id);
      this.database
        .prepare(
          `UPDATE index_jobs
           SET status = 'failed', error = 'Superseded by a newer embedding profile', updated_at = ?
           WHERE embedding_generation_id != ? AND status IN ('pending', 'running')`,
        )
        .run(timestamp, id);

      if (!resumesCurrentGeneration || !existing?.vectors_reset_at) {
        this.database.exec('DROP TABLE IF EXISTS memory_current_vectors');
        this.database.exec('DROP TABLE IF EXISTS memory_vectors');
        this.ensureVectorTables();
        this.prepare('UPDATE memory_segments SET model_profile_id = NULL').run();
        this.database
          .prepare(
            `UPDATE memories SET index_status = 'pending'
             WHERE current_revision_id IN (
               SELECT id FROM memory_revisions WHERE recorded_at <= ?
             )`,
          )
          .run(cutoff);
        this.database
          .prepare(
            `UPDATE index_jobs
             SET status = 'failed', error = 'Superseded by embedding index rebuild', updated_at = ?
             WHERE embedding_generation_id IS NULL AND status IN ('pending', 'running')`,
          )
          .run(timestamp);
        this.database
          .prepare(
            `UPDATE embedding_index_generations
             SET vectors_reset_at = ?, updated_at = ? WHERE id = ?`,
          )
          .run(timestamp, timestamp, id);
      }

      const revisions = this.allRows(
        'SELECT id FROM memory_revisions WHERE recorded_at <= ? ORDER BY recorded_at, id',
        cutoff,
      );
      const insert = this.prepare(
        `INSERT OR IGNORE INTO index_jobs(
           id, revision_id, status, attempts, created_at, updated_at, embedding_generation_id
         ) VALUES (?, ?, 'pending', 0, ?, ?, ?)`,
      );
      for (const revision of revisions) {
        insert.run(randomUUID(), String(revision.id), timestamp, timestamp, id);
      }
      this.database
        .prepare(
          `UPDATE index_jobs
           SET status = 'pending', error = NULL, updated_at = ?
           WHERE embedding_generation_id = ? AND (status = 'failed' OR (status = 'running' AND claim_owner IS NULL))`,
        )
        .run(timestamp, id);
      this.database
        .prepare(
          `UPDATE embedding_index_generations
           SET status = 'running', is_current = 1, error = NULL, updated_at = ? WHERE id = ?`,
        )
        .run(timestamp, id);
    });
    const progress = this.embeddingGenerationProgress(profile);
    if (!progress) throw new Error('Embedding generation was not created');
    return progress;
  }

  public finishEmbeddingGeneration(profile: EmbeddingIndexProfile): EmbeddingGenerationProgress {
    const id = embeddingProfileId(profile);
    const progress = this.embeddingGenerationProgress(profile);
    if (!progress) throw new Error('Embedding generation not found');
    if (!progress.isCurrent) {
      throw new Error('Embedding generation was superseded before it could be finalized');
    }
    const timestamp = now();
    if (progress.pending === 0 && progress.running === 0 && progress.failed === 0) {
      this.database
        .prepare(
          `UPDATE embedding_index_generations
           SET status = 'complete', completed_at = ?, error = NULL, updated_at = ? WHERE id = ?`,
        )
        .run(timestamp, timestamp, id);
    } else {
      this.database
        .prepare(
          `UPDATE embedding_index_generations
           SET status = 'failed', error = ?, updated_at = ? WHERE id = ?`,
        )
        .run(
          `${String(progress.pending + progress.running + progress.failed)} revisions remain incomplete`,
          timestamp,
          id,
        );
    }
    const finalProgress = this.embeddingGenerationProgress(profile);
    if (!finalProgress) throw new Error('Embedding generation disappeared while finalizing');
    return finalProgress;
  }

  public finishReadyEmbeddingGenerations(): number {
    const timestamp = now();
    return Number(
      this.database
        .prepare(
          `UPDATE embedding_index_generations AS generation
         SET status = 'complete', completed_at = ?, error = NULL, updated_at = ?
         WHERE status = 'running' AND is_current = 1
           AND EXISTS (
             SELECT 1 FROM index_jobs job WHERE job.embedding_generation_id = generation.id
           )
           AND NOT EXISTS (
             SELECT 1 FROM index_jobs job
             WHERE job.embedding_generation_id = generation.id AND job.status != 'complete'
           )`,
        )
        .run(timestamp, timestamp).changes,
    );
  }

  public queueAllCurrentForReindex(): number {
    const rows = this.allRows(
      `SELECT memory.current_revision_id
       FROM memories memory
       JOIN spaces space ON space.id = memory.space_id AND space.deleted_at IS NULL
       WHERE memory.state != 'deleted'`,
    );
    const timestamp = now();
    let queued = 0;
    transaction(this.database, () => {
      const insert = this.prepare(
        `INSERT INTO index_jobs(id, revision_id, status, attempts, created_at, updated_at)
         VALUES (?, ?, 'pending', 0, ?, ?)`,
      );
      const mark = this.prepare(
        "UPDATE memories SET index_status = 'pending' WHERE current_revision_id = ?",
      );
      for (const row of rows) {
        const revisionId = String(row.current_revision_id);
        const existing = this.getRow(
          "SELECT 1 FROM index_jobs WHERE revision_id = ? AND status IN ('pending', 'running')",
          revisionId,
        );
        if (existing) continue;
        insert.run(randomUUID(), revisionId, timestamp, timestamp);
        mark.run(revisionId);
        queued += 1;
      }
    });
    return queued;
  }

  public exportSnapshot(): Row {
    const memoryIds = this.allRows('SELECT id FROM memories ORDER BY created_at, id').map((row) =>
      String(row.id),
    );
    const links = this.allRows('SELECT * FROM memory_links ORDER BY created_at, id').map((row) =>
      this.linkFromRow(row),
    );
    const feedback = this.allRows('SELECT * FROM memory_feedback ORDER BY created_at, id').map(
      (row) => this.feedbackFromRow(row),
    );
    const stateEvents = this.allRows(
      'SELECT * FROM memory_state_events ORDER BY recorded_at, memory_id, event_number',
    ).map((row) => ({
      id: String(row.id),
      memoryId: String(row.memory_id),
      eventNumber: Number(row.event_number),
      state: String(row.state),
      recordedAt: String(row.recorded_at),
    }));
    const mergeOperations = this.allRows(
      'SELECT * FROM memory_merge_operations ORDER BY created_at, id',
    ).map((operation) => ({
      id: String(operation.id),
      spaceId: String(operation.space_id),
      canonicalMemoryId: String(operation.canonical_memory_id),
      canonicalRevisionId: String(operation.canonical_revision_id),
      actorId: optionalString(operation.actor_id),
      reason: optionalString(operation.reason),
      metadata: parseObject(operation.metadata_json),
      createdAt: String(operation.created_at),
      members: this.allRows(
        `SELECT duplicate_memory_id, duplicate_revision_id FROM memory_merge_members
         WHERE operation_id = ? ORDER BY duplicate_memory_id`,
        String(operation.id),
      ).map((member) => ({
        memoryId: String(member.duplicate_memory_id),
        revisionId: String(member.duplicate_revision_id),
      })),
    }));
    const redirectEvents = this.allRows(
      'SELECT * FROM memory_redirect_events ORDER BY created_at, id',
    ).map((redirect) => ({
      id: String(redirect.id),
      sourceMemoryId: String(redirect.source_memory_id),
      canonicalMemoryId: String(redirect.canonical_memory_id),
      operationId: String(redirect.operation_id),
      direct: Number(redirect.direct) === 1,
      createdAt: String(redirect.created_at),
    }));
    return {
      exportedAt: now(),
      spaces: this.allRows('SELECT * FROM spaces ORDER BY created_at, id').map((space) =>
        this.spaceFromRow(space),
      ),
      memories: memoryIds.map((memoryId) => {
        const memory = this.getMemory(memoryId, { includeDeletedSpace: true });
        return {
          ...memory,
          history: this.getHistory(memory.id),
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

  private deleteMemoryRows(memoryId: string): void {
    const segmentIds = this.allRows(
      'SELECT id FROM memory_segments WHERE memory_id = ?',
      memoryId,
    ).map((row) => String(row.id));
    this.prepare('DELETE FROM memory_fts WHERE memory_id = ?').run(memoryId);
    if (this.vectorAvailable) {
      const removeVector = this.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
      const removeCurrentVector = this.prepare(
        'DELETE FROM memory_current_vectors WHERE segment_id = ?',
      );
      for (const segmentId of segmentIds) {
        removeVector.run(segmentId);
        removeCurrentVector.run(segmentId);
      }
    }
    this.database
      .prepare(
        `DELETE FROM memory_redirect_events
         WHERE source_memory_id = ? OR canonical_memory_id = ?`,
      )
      .run(memoryId, memoryId);
    this.database
      .prepare('DELETE FROM memory_merge_members WHERE duplicate_memory_id = ?')
      .run(memoryId);
    this.database
      .prepare('DELETE FROM memory_merge_operations WHERE canonical_memory_id = ?')
      .run(memoryId);
    this.database
      .prepare(
        `DELETE FROM memory_merge_operations
         WHERE NOT EXISTS (
           SELECT 1 FROM memory_merge_members member
           WHERE member.operation_id = memory_merge_operations.id
         )`,
      )
      .run();
    this.database
      .prepare('DELETE FROM memory_links WHERE from_memory_id = ? OR to_memory_id = ?')
      .run(memoryId, memoryId);
    this.prepare('DELETE FROM memory_feedback WHERE memory_id = ?').run(memoryId);
    this.prepare('DELETE FROM memory_state_events WHERE memory_id = ?').run(memoryId);
    this.database
      .prepare(
        'DELETE FROM index_jobs WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.prepare('DELETE FROM memory_segments WHERE memory_id = ?').run(memoryId);
    this.database
      .prepare(
        'DELETE FROM revision_sources WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.database
      .prepare(
        'DELETE FROM revision_tags WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.prepare('DELETE FROM memory_revisions WHERE memory_id = ?').run(memoryId);
    this.prepare('DELETE FROM memories WHERE id = ?').run(memoryId);
  }

  public deleteMemory(memoryId: string): boolean {
    const memory = this.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    if (!memory) return false;
    this.assertSpace(String(memory.space_id));
    transaction(this.database, () => this.deleteMemoryRows(memoryId));
    return true;
  }

  public purgeDeleted(): number {
    const ids = this.allRows("SELECT id FROM memories WHERE state = 'deleted'").map((row) =>
      String(row.id),
    );
    transaction(this.database, () => {
      for (const memoryId of ids) this.deleteMemoryRows(memoryId);
    });
    return ids.length;
  }

  public close(): void {
    this.database.exec('PRAGMA optimize');
    this.database.close();
  }
}

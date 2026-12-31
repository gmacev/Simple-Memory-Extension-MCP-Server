import type { AppConfig } from '../config.js';
import type { MemoryRecord, SegmentRecord } from '../domain/types.js';
import { segmentTimes } from '../retrieval/temporal.js';
import { configuredEmbeddingProfile, embeddingProfileId } from './embedding-profile.js';
import type { MemoryReads } from './memory-reads.js';
import { transaction } from './sqlite.js';
import type { SqliteSession } from './sqlite-session.js';
import { float32Buffer, now, optionalNumber, optionalString } from './values.js';

const VECTOR_UNBOUNDED_FUTURE = '9999-12-31T23:59:59.999Z';

export class IndexStorage {
  private readonly ensuredModelProfileIds = new Set<string>();
  public constructor(
    private readonly sql: SqliteSession,
    private readonly reads: MemoryReads,
    private readonly config: AppConfig,
  ) {}

  public ensureVectorTables(): boolean {
    this.sql.database.exec(
      `CREATE VIRTUAL TABLE IF NOT EXISTS memory_vectors USING vec0(
        segment_id TEXT PRIMARY KEY,
        embedding float[${this.config.embeddingDimension}],
        model_profile_id TEXT PARTITION KEY
      )`,
    );
    let initializedCurrentVectors = false;
    transaction(this.sql.database, () => {
      const currentVectorTableExists =
        this.sql.database
          .prepare(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_current_vectors'",
          )
          .get() !== undefined;
      this.sql.database.exec(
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
        this.sql.database.exec(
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

  public ensureModelProfile(input: {
    provider: string;
    model: string;
    modelRevision: string;
    dimensions: number;
    instructionHash: string;
  }): string {
    const id = embeddingProfileId(input);
    if (this.ensuredModelProfileIds.has(id)) return id;
    this.sql.database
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
    transaction(this.sql.database, () => {
      const preserveExisting =
        options.preserveExisting ||
        (options.requireActiveProfile && !this.acceptsEmbeddingProfile());
      const prior = this.sql.allRows(
        'SELECT id, path, content_hash, token_count FROM memory_segments WHERE revision_id = ? ORDER BY ordinal',
        revisionId,
      );
      if (prior.length > 0) {
        if (preserveExisting) return;
        // Exact tokenization usually changes only the estimates from the lexical pass.
        if (
          options.reuseLexical &&
          prior.length === segments.length &&
          !this.sql.getRow(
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
          const update = this.sql.prepare(
            'UPDATE memory_segments SET token_count = ? WHERE id = ?',
          );
          for (const [i, segment] of segments.entries()) {
            if (segment.tokenCount !== prior[i]?.token_count)
              update.run(segment.tokenCount, segment.id);
          }
          return;
        }
        if (this.sql.vectorAvailable) {
          const removeVector = this.sql.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
          const removeCurrentVector = this.sql.prepare(
            'DELETE FROM memory_current_vectors WHERE segment_id = ?',
          );
          for (const row of prior) {
            removeVector.run(String(row.id));
            removeCurrentVector.run(String(row.id));
          }
        }
        this.sql.prepare('DELETE FROM memory_fts WHERE revision_id = ?').run(revisionId);
        this.sql.prepare('DELETE FROM memory_segments WHERE revision_id = ?').run(revisionId);
      }
      const insertSegment = this.sql.prepare(
        `INSERT INTO memory_segments(
          id, memory_id, revision_id, space_id, ordinal, path, text, token_count, content_hash
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      );
      const insertFts = this.sql.prepare(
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

  public projectSegmentTimes(revisionId: string): void {
    const revision = this.sql.requireRow(
      'SELECT observed_at FROM memory_revisions WHERE id = ?',
      revisionId,
    );
    const segments = this.sql
      .allRows('SELECT id, path, text FROM memory_segments WHERE revision_id = ?', revisionId)
      .map((row) => ({ id: String(row.id), path: String(row.path), text: String(row.text) }));
    const insert = this.sql.prepare(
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
    this.sql
      .prepare('INSERT OR IGNORE INTO memory_temporal_revisions(revision_id) VALUES (?)')
      .run(revisionId);
  }

  public indexVectors(
    segments: SegmentRecord[],
    vectors: ReadonlyArray<ArrayLike<number>>,
    modelProfileId: string,
    requireActiveProfile = false,
  ): boolean {
    if (!this.sql.vectorAvailable) throw new Error('sqlite-vec is unavailable');
    if (segments.length !== vectors.length) throw new Error('Segment/vector count mismatch');
    return transaction(this.sql.database, () => {
      if (requireActiveProfile && !this.acceptsEmbeddingProfile(modelProfileId)) return false;
      const remove = this.sql.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
      const removeCurrent = this.sql.prepare(
        'DELETE FROM memory_current_vectors WHERE segment_id = ?',
      );
      const segmentExists = this.sql.prepare(
        'SELECT 1 FROM memory_segments WHERE id = ? AND revision_id = ?',
      );
      const insert = this.sql.prepare(
        `INSERT INTO memory_vectors(segment_id, embedding, model_profile_id)
         VALUES (?, ?, ?)`,
      );
      const insertCurrent = this.sql.prepare(
        `INSERT INTO memory_current_vectors(
           segment_id, embedding, model_profile_id, memory_id, space_id,
           memory_state, space_state, kind, confidence, salience,
           valid_from, valid_to, expires_at, recorded_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS REAL), CAST(? AS REAL), ?, ?, ?, ?)`,
      );
      const markProfile = this.sql.prepare(
        'UPDATE memory_segments SET model_profile_id = ? WHERE id = ?',
      );
      const firstSegment = segments[0];
      if (!firstSegment) return true;
      const current = this.sql.requireRow(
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
    const active = this.sql.getRow(
      'SELECT id FROM embedding_index_generations WHERE is_current = 1',
    );
    return !active || active.id === id;
  }

  public revisionForIndex(revisionId: string): MemoryRecord {
    const row = this.sql.getRow('SELECT memory_id FROM memory_revisions WHERE id = ?', revisionId);
    if (!row) throw new Error(`Revision not found: ${revisionId}`);
    return this.reads.getMemory(String(row.memory_id), { revisionId, includeDeletedSpace: true });
  }

  public segmentsForRevision(revisionId: string): SegmentRecord[] {
    return this.sql
      .allRows(
        `SELECT id, memory_id, revision_id, space_id, ordinal, path, text, token_count, content_hash
       FROM memory_segments WHERE revision_id = ? ORDER BY ordinal`,
        revisionId,
      )
      .map((row) => ({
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
}

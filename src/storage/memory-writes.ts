import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { MemoryIdentityConflictError } from '../domain/errors.js';
import { contentHash, stableStringify } from '../domain/json.js';
import { validatePreference } from '../domain/preferences.js';
import type {
  JsonObject,
  MemoryCreateInput,
  MemoryInput,
  MemoryMergeInput,
  MemoryMergeResult,
  MemoryRecord,
  MemoryReviseInput,
  MemoryRevision,
  MemoryState,
} from '../domain/types.js';
import { searchableProjection } from '../indexing/projector.js';
import { insertPendingIndexJob } from './index-jobs.js';
import type { MemoryReads } from './memory-reads.js';
import type { RecordMappers } from './record-mappers.js';
import { memoryStateSchema } from './row-schemas.js';
import type { Spaces } from './spaces.js';
import { transaction } from './sqlite.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import {
  assertTemporalRange,
  normalizeLogicalKey,
  normalizeTags,
  now,
  optionalString,
} from './values.js';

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
  input: MemoryInput | MemoryRevision,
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

export class MemoryWrites {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly spaces: Spaces,
    private readonly records: RecordMappers,
    private readonly reads: MemoryReads,
  ) {}

  private matchesCreatePayload(existing: Row, payload: JsonObject): boolean {
    if (existing.content_hash === contentHash(payload)) return true;

    // Historical hashes sort JSON keys using localeCompare. Different locales or
    // distinct keys that collate equally can change a hash without changing data.
    // Sources were inserted in request order, but their public IDs are random.
    const row = this.sql.requireRow(
      'SELECT * FROM memory_revisions WHERE id = ?',
      String(existing.revision_id),
    );
    const original = this.records.revisionFromRow(row, undefined, 'rowid');
    return isDeepStrictEqual(
      payload,
      canonicalRevisionPayload(original, original.tags.sort(), original.metadata),
    );
  }

  public createMemory(input: MemoryCreateInput, actor: string | null = null): MemoryRecord {
    const spaceId = input.spaceId ?? 'default';
    this.spaces.assertSpace(spaceId);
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
    const createdId = transaction(this.sql.database, (): string => {
      if (input.idempotencyKey) {
        const existing = this.sql.getRow(
          `SELECT m.id, m.logical_key, r.id AS revision_id, r.actor, r.content_hash
           FROM memories m
           JOIN memory_revisions r ON r.memory_id = m.id AND r.revision_number = 1
           WHERE m.space_id = ? AND m.idempotency_key = ?`,
          spaceId,
          input.idempotencyKey,
        );
        if (existing) {
          // A retry still refers to the original create after subsequent revisions.
          if (
            existing.logical_key !== logicalKey ||
            existing.actor !== actor ||
            !this.matchesCreatePayload(existing, canonicalRevisionPayload(input, tags, metadata))
          ) {
            throw new Error(
              'Memory create idempotency conflict: use a new idempotencyKey for a different request.',
            );
          }
          return String(existing.id);
        }
      }
      validatePreference(input);
      if (logicalKey) {
        const existing = this.sql.getRow(
          'SELECT * FROM memories WHERE space_id = ? AND logical_key = ?',
          spaceId,
          logicalKey,
        );
        if (existing) throw this.identityConflict(existing, logicalKey);
      }
      this.sql.database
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
      this.sql.database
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
      insertPendingIndexJob(this.sql, revisionId, timestamp);
      return memoryId;
    });
    return this.reads.getMemory(createdId);
  }

  public reviseMemory(
    memoryId: string,
    request: MemoryReviseInput,
    expectedRevisionId: string,
    actor: string | null = null,
  ): MemoryRecord {
    const current = this.reads.getMemory(memoryId);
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
    transaction(this.sql.database, () => {
      const changed = this.sql.database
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
        const canonicalMemoryId = this.reads.redirectTarget(memoryId);
        if (canonicalMemoryId) {
          throw new Error(
            `Merged memories cannot be revised; revise canonical memory ${canonicalMemoryId}`,
          );
        }
        throw new Error('Revision conflict during update');
      }
      // Retire the old head atomically. Historical vectors remain searchable by time.
      if (this.sql.vectorAvailable) {
        const remove = this.sql.prepare('DELETE FROM memory_current_vectors WHERE segment_id = ?');
        for (const row of this.sql.allRows(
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
      insertPendingIndexJob(this.sql, revisionId, timestamp);
    });
    return this.reads.getMemory(memoryId);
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
    this.sql.database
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
    const insertTag = this.sql.prepare('INSERT INTO revision_tags(revision_id, tag) VALUES (?, ?)');
    for (const tag of args.tags) insertTag.run(args.id, tag);
    const insertSource = this.sql.prepare(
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

  private identityConflict(memory: Row, logicalKey: string): MemoryIdentityConflictError {
    const matchedMemoryId = String(memory.id);
    const canonicalMemoryId = this.reads.resolveCanonicalMemoryId(matchedMemoryId);
    const canonical = this.sql.requireRow('SELECT * FROM memories WHERE id = ?', canonicalMemoryId);
    return new MemoryIdentityConflictError({
      spaceId: String(memory.space_id),
      logicalKey,
      matchedMemoryId,
      canonicalMemoryId,
      currentRevisionId: String(canonical.current_revision_id),
      state: memoryStateSchema.parse(canonical.state),
    });
  }

  public setState(memoryId: string, state: MemoryState): MemoryRecord {
    const current = this.reads.getMemory(memoryId);
    if (state === 'active' && current.canonicalMemoryId) {
      throw new Error(
        `Merged memories cannot be restored; use canonical memory ${current.canonicalMemoryId}`,
      );
    }
    if (current.state === 'deleted' && state !== 'deleted') {
      throw new Error('Deleted memories cannot be restored or archived');
    }
    if (current.state === state) return current;
    const latestEvent = this.sql.requireRow(
      `SELECT recorded_at FROM memory_state_events
       WHERE memory_id = ? ORDER BY event_number DESC LIMIT 1`,
      memoryId,
    );
    const previousTimestamp = Date.parse(String(latestEvent.recorded_at));
    const timestamp = new Date(Math.max(Date.now(), previousTimestamp + 1)).toISOString();
    transaction(this.sql.database, () => {
      const redirectGuard =
        state === 'active'
          ? `AND NOT EXISTS (
               SELECT 1 FROM memory_redirect_events redirect
               WHERE redirect.source_memory_id = memories.id
             )`
          : '';
      const result = this.sql.database
        .prepare(
          `UPDATE memories SET state = ?, updated_at = ?
           WHERE id = ? AND state = ? ${redirectGuard}`,
        )
        .run(state, timestamp, memoryId, current.state);
      if (result.changes !== 1) {
        const canonicalMemoryId = state === 'active' ? this.reads.redirectTarget(memoryId) : null;
        if (canonicalMemoryId) {
          throw new Error(
            `Merged memories cannot be restored; use canonical memory ${canonicalMemoryId}`,
          );
        }
        throw new Error('Memory state changed concurrently');
      }
      this.sql.database
        .prepare(
          `INSERT INTO memory_state_events(id, memory_id, event_number, state, recorded_at)
           SELECT ?, ?, COALESCE(MAX(event_number), 0) + 1, ?, ?
           FROM memory_state_events WHERE memory_id = ?`,
        )
        .run(randomUUID(), memoryId, state, timestamp, memoryId);
      this.spaces.updateCurrentVectorState('memory', memoryId);
    });
    return this.reads.getMemory(memoryId);
  }

  private mergeResult(operationId: string): MemoryMergeResult {
    const operation = this.sql.requireRow(
      'SELECT * FROM memory_merge_operations WHERE id = ?',
      operationId,
    );
    const mergedMemoryIds = this.sql
      .allRows(
        `SELECT duplicate_memory_id FROM memory_merge_members
       WHERE operation_id = ? ORDER BY duplicate_memory_id`,
        operationId,
      )
      .map((row) => String(row.duplicate_memory_id));
    const redirectedMemoryIds = this.sql
      .allRows(
        `SELECT source_memory_id FROM memory_redirect_events
       WHERE operation_id = ? ORDER BY source_memory_id`,
        operationId,
      )
      .map((row) => String(row.source_memory_id));
    return {
      operationId,
      canonicalMemory: this.reads.getMemory(String(operation.canonical_memory_id)),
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

    const operationId = transaction(this.sql.database, (): string => {
      if (idempotencyKey) {
        const existing = this.sql.getRow(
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

      const canonical = this.sql.getRow(
        'SELECT * FROM memories WHERE id = ?',
        input.canonicalMemoryId,
      );
      if (!canonical) throw new Error(`Memory not found: ${input.canonicalMemoryId}`);
      if (canonical.state !== 'active') throw new Error('Canonical memory must be active');
      if (String(canonical.current_revision_id) !== input.expectedCanonicalRevisionId) {
        throw new Error(
          `Revision conflict: expected ${input.expectedCanonicalRevisionId}, current is ${String(canonical.current_revision_id)}`,
        );
      }
      const canonicalRedirect = this.reads.redirectTarget(input.canonicalMemoryId);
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
        const memory = this.sql.getRow('SELECT * FROM memories WHERE id = ?', duplicate.memoryId);
        if (!memory) throw new Error(`Memory not found: ${duplicate.memoryId}`);
        if (String(memory.space_id) !== String(canonical.space_id)) {
          throw new Error('Merged memories must belong to the same space');
        }
        if (String(memory.current_revision_id) !== duplicate.expectedRevisionId) {
          throw new Error(
            `Revision conflict for ${duplicate.memoryId}: expected ${duplicate.expectedRevisionId}, current is ${String(memory.current_revision_id)}`,
          );
        }
        const existingRedirect = this.reads.redirectTarget(duplicate.memoryId);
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
          : this.sql
              .allRows(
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
              )
              .map((row) => String(row.source_memory_id));

      const latestState = this.sql.getRow(
        `SELECT MAX(recorded_at) AS recorded_at FROM memory_state_events
         WHERE memory_id IN (${duplicatePlaceholders})`,
        ...duplicateIds,
      );
      const previousTimestamp = latestState?.recorded_at
        ? Date.parse(String(latestState.recorded_at))
        : 0;
      const timestamp = new Date(Math.max(Date.now(), previousTimestamp + 1)).toISOString();
      const operationId = randomUUID();
      this.sql.database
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
      const insertMember = this.sql.prepare(
        `INSERT INTO memory_merge_members(
           operation_id, duplicate_memory_id, duplicate_revision_id
         ) VALUES (?, ?, ?)`,
      );
      const insertRedirect = this.sql.prepare(
        `INSERT INTO memory_redirect_events(
           id, source_memory_id, canonical_memory_id, operation_id, direct, created_at
         ) VALUES (?, ?, ?, ?, ?, ?)`,
      );
      const archive = this.sql.prepare(
        `UPDATE memories SET state = 'archived', updated_at = ?
         WHERE id = ? AND state = 'active' AND current_revision_id = ?`,
      );
      const insertStateEvent = this.sql.prepare(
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
        this.spaces.updateCurrentVectorState('memory', duplicate.memoryId);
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

  private deleteMemoryRows(memoryId: string): void {
    const segmentIds = this.sql
      .allRows('SELECT id FROM memory_segments WHERE memory_id = ?', memoryId)
      .map((row) => String(row.id));
    this.sql.prepare('DELETE FROM memory_fts WHERE memory_id = ?').run(memoryId);
    if (this.sql.vectorAvailable) {
      const removeVector = this.sql.prepare('DELETE FROM memory_vectors WHERE segment_id = ?');
      const removeCurrentVector = this.sql.prepare(
        'DELETE FROM memory_current_vectors WHERE segment_id = ?',
      );
      for (const segmentId of segmentIds) {
        removeVector.run(segmentId);
        removeCurrentVector.run(segmentId);
      }
    }
    this.sql.database
      .prepare(
        `DELETE FROM memory_redirect_events
         WHERE source_memory_id = ? OR canonical_memory_id = ?`,
      )
      .run(memoryId, memoryId);
    this.sql.database
      .prepare('DELETE FROM memory_merge_members WHERE duplicate_memory_id = ?')
      .run(memoryId);
    this.sql.database
      .prepare('DELETE FROM memory_merge_operations WHERE canonical_memory_id = ?')
      .run(memoryId);
    this.sql.database
      .prepare(
        `DELETE FROM memory_merge_operations
         WHERE NOT EXISTS (
           SELECT 1 FROM memory_merge_members member
           WHERE member.operation_id = memory_merge_operations.id
         )`,
      )
      .run();
    this.sql.database
      .prepare('DELETE FROM memory_links WHERE from_memory_id = ? OR to_memory_id = ?')
      .run(memoryId, memoryId);
    this.sql.prepare('DELETE FROM memory_feedback WHERE memory_id = ?').run(memoryId);
    this.sql.prepare('DELETE FROM memory_state_events WHERE memory_id = ?').run(memoryId);
    this.sql.database
      .prepare(
        'DELETE FROM index_jobs WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.sql.prepare('DELETE FROM memory_segments WHERE memory_id = ?').run(memoryId);
    this.sql.database
      .prepare(
        'DELETE FROM revision_sources WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.sql.database
      .prepare(
        'DELETE FROM revision_tags WHERE revision_id IN (SELECT id FROM memory_revisions WHERE memory_id = ?)',
      )
      .run(memoryId);
    this.sql.prepare('DELETE FROM memory_revisions WHERE memory_id = ?').run(memoryId);
    this.sql.prepare('DELETE FROM memories WHERE id = ?').run(memoryId);
  }

  public deleteMemory(memoryId: string): boolean {
    const memory = this.sql.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    if (!memory) return false;
    this.spaces.assertSpace(String(memory.space_id));
    transaction(this.sql.database, () => this.deleteMemoryRows(memoryId));
    return true;
  }

  public purgeDeleted(): number {
    const ids = this.sql
      .allRows("SELECT id FROM memories WHERE state = 'deleted'")
      .map((row) => String(row.id));
    transaction(this.sql.database, () => {
      for (const memoryId of ids) this.deleteMemoryRows(memoryId);
    });
    return ids.length;
  }
}

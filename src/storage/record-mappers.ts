import { parseJsonValue } from '../domain/json.js';
import type {
  ContentFeedbackSignal,
  FeedbackStatus,
  FeedbackSummary,
  MemoryFeedback,
  MemoryHistoryRevision,
  MemoryRecord,
  MemoryRevision,
  MemorySearchRecord,
  MemorySearchRevision,
  MemoryState,
  MemorySummaryRecord,
  SourceInput,
} from '../domain/types.js';
import {
  contentFeedbackSignalSchema,
  feedbackActorTypeSchema,
  memoryIndexStatusSchema,
  memoryStateSchema,
  parseObject,
  storedFeedbackScopeSchema,
} from './row-schemas.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import { optionalNumber, optionalString } from './values.js';

export interface RevisionRelations {
  sourcesByRevisionId: Map<string, SourceInput[]>;
  tagsByRevisionId: Map<string, string[]>;
}

interface MemoryIdentityInfo {
  logicalKey: string | null;
  canonicalMemoryId: string | null;
  mergedMemoryCount: number;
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

function revisionAttributes(row: Row) {
  return {
    salience: optionalNumber(row.salience),
    confidence: optionalNumber(row.confidence),
    observedAt: optionalString(row.observed_at),
    validFrom: optionalString(row.valid_from),
    validTo: optionalString(row.valid_to),
    expiresAt: optionalString(row.expires_at),
    reviewAfter: optionalString(row.review_after),
    recordedAt: String(row.recorded_at),
  };
}

function joinedFields(row: Row, identities: Map<string, MemoryIdentityInfo>, state?: MemoryState) {
  const memoryId = String(row.memory_record_id);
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
  };
}

export class RecordMappers {
  public constructor(private readonly sql: SqliteSession) {}

  private sourceFromRow(row: Row): SourceInput {
    const result: SourceInput = { metadata: parseObject(row.metadata_json) };
    if (typeof row.uri === 'string') result.uri = row.uri;
    if (typeof row.label === 'string') result.label = row.label;
    if (typeof row.type === 'string') result.type = row.type;
    if (typeof row.observed_at === 'string') result.observedAt = row.observed_at;
    return result;
  }

  public loadRevisionRelations(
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
      for (const row of this.sql.allRows(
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
      for (const row of this.sql.allRows(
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

  public loadRevisionTags(revisionIds: string[]): Map<string, string[]> {
    const uniqueIds = [...new Set(revisionIds)];
    const tagsByRevisionId = new Map<string, string[]>();
    for (let offset = 0; offset < uniqueIds.length; offset += 500) {
      const batch = uniqueIds.slice(offset, offset + 500);
      if (batch.length === 0) continue;
      const placeholders = batch.map(() => '?').join(',');
      for (const row of this.sql.allRows(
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

  public feedbackFromRow(row: Row): MemoryFeedback {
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

  public loadFeedbackSummaries(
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
      const rows = this.sql.allRows(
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

  public revisionFromRow(
    row: Row,
    relations?: RevisionRelations,
    sourceOrder: 'id' | 'rowid' = 'id',
  ): MemoryRevision {
    const revisionId = String(row.revision_id ?? row.id);
    const tags = relations
      ? (relations.tagsByRevisionId.get(revisionId) ?? [])
      : this.sql
          .allRows('SELECT tag FROM revision_tags WHERE revision_id = ? ORDER BY tag', revisionId)
          .map((tag) => String(tag.tag));
    const sources = relations
      ? (relations.sourcesByRevisionId.get(revisionId) ?? [])
      : this.sql
          .allRows(
            `SELECT * FROM revision_sources WHERE revision_id = ? ORDER BY ${sourceOrder}`,
            revisionId,
          )
          .map((source) => this.sourceFromRow(source));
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
      ...revisionAttributes(row),
      actor: optionalString(row.actor),
      contentHash: String(row.content_hash),
      searchableText: String(row.searchable_text),
    };
  }

  public historyRevisionFromRow(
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
      ...revisionAttributes(row),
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
      ...revisionAttributes(row),
      searchableText: String(row.searchable_text),
    };
  }

  public loadIdentityInfo(memories: Row[], atTime?: string): Map<string, MemoryIdentityInfo> {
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
    const rows = this.sql.allRows(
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

  public memoryFromRows(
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

  public summaryMemoryFromJoinedRow(
    row: Row,
    tagsByRevisionId: Map<string, string[]>,
    feedbackSummaries: Map<string, FeedbackSummary>,
    identities: Map<string, MemoryIdentityInfo>,
  ): MemorySummaryRecord {
    const revisionId = String(row.revision_id);
    return {
      ...joinedFields(row, identities),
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

  public searchMemoryFromJoinedRow(
    row: Row,
    relations: RevisionRelations,
    feedbackSummaries: Map<string, FeedbackSummary>,
    identities: Map<string, MemoryIdentityInfo>,
    state?: MemoryState,
  ): MemorySearchRecord {
    const revisionId = String(row.revision_id);
    return {
      ...joinedFields(row, identities, state),
      revision: this.searchRevisionFromRow(row, relations),
      feedbackSummary: feedbackSummaries.get(revisionId) ?? emptyFeedbackSummary(revisionId),
    };
  }
}

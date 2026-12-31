import type { SQLInputValue } from 'node:sqlite';
import * as z from 'zod/v4';
import { parseJsonValue } from '../domain/json.js';
import { validTopic } from '../domain/preferences.js';
import type {
  LogicalMemoryResolution,
  MemoryHistoryPage,
  MemoryListFilters,
  MemoryListPage,
  MemoryRecord,
  MemoryRevision,
  MemorySearchRecord,
  MemoryState,
} from '../domain/types.js';
import { passageRef } from '../retrieval/passage-ref.js';
import { compileSchema } from '../validation.js';
import {
  type CandidateFilters,
  candidateClauses,
  type RankedSegment,
} from './candidate-queries.js';
import type { RecordMappers, RevisionRelations } from './record-mappers.js';
import { memoryStateSchema } from './row-schemas.js';
import type { Spaces } from './spaces.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import { normalizeLogicalKey, normalizeTags } from './values.js';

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

const listCursorSchema = compileSchema(z.object({ updatedAt: z.string(), id: z.string() }));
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

export class MemoryReads {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly spaces: Spaces,
    private readonly records: RecordMappers,
  ) {}

  public redirectTarget(memoryId: string, atTime?: string): string | null {
    const row = this.sql.getRow(
      `SELECT canonical_memory_id FROM memory_redirect_events
       WHERE source_memory_id = ? ${atTime ? 'AND created_at <= ?' : ''}
       ORDER BY created_at DESC, id DESC LIMIT 1`,
      memoryId,
      ...(atTime ? [atTime] : []),
    );
    return row ? String(row.canonical_memory_id) : null;
  }

  public resolveCanonicalMemoryId(memoryId: string, atTime?: string): string {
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

  public getMemory(
    memoryId: string,
    options: { revisionId?: string; atTime?: string; includeDeletedSpace?: boolean } = {},
  ): MemoryRecord {
    const memory = this.sql.getRow('SELECT * FROM memories WHERE id = ?', memoryId);
    if (!memory) throw new Error(`Memory not found: ${memoryId}`);
    if (!options.includeDeletedSpace) this.spaces.assertSpace(String(memory.space_id));
    let revision: Row | undefined;
    if (options.revisionId) {
      revision = this.sql.getRow(
        'SELECT *, id AS revision_id FROM memory_revisions WHERE id = ? AND memory_id = ?',
        options.revisionId,
        memoryId,
      );
    } else if (options.atTime) {
      revision = this.sql.getRow(
        `SELECT *, id AS revision_id FROM memory_revisions
           WHERE memory_id = ? AND recorded_at <= ?
           ORDER BY revision_number DESC LIMIT 1`,
        memoryId,
        options.atTime,
      );
    } else {
      revision = this.sql.getRow(
        'SELECT *, id AS revision_id FROM memory_revisions WHERE id = ?',
        String(memory.current_revision_id),
      );
    }
    if (!revision) throw new Error('No memory revision exists at the requested point in time');
    let state: MemoryState | undefined;
    if (options.atTime) {
      const stateRow = this.sql.getRow(
        `SELECT state FROM memory_state_events
         WHERE memory_id = ? AND recorded_at <= ?
         ORDER BY recorded_at DESC, event_number DESC LIMIT 1`,
        memoryId,
        options.atTime,
      );
      if (!stateRow) throw new Error('No memory state exists at the requested point in time');
      state = memoryStateSchema.parse(stateRow.state);
    }
    return this.records.memoryFromRows(memory, revision, state, options.atTime);
  }

  // Reranking can outlive the lexical pass. Check both job state and the
  // selected text before returning a reference to a possibly re-split segment.
  public isStablePassage(segment: RankedSegment): boolean {
    return !!this.sql.getRow(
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
    return !!this.sql.getRow(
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
    const row = this.sql.getRow(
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
    this.spaces.assertSpace(spaceId);
    const logicalKey = normalizeLogicalKey(logicalKeyInput);
    if (!logicalKey) throw new Error('logicalKey must contain non-whitespace text');
    const matched = this.sql.getRow(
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

  private statesAtTime(memoryIds: string[], atTime: string): Map<string, MemoryState> {
    if (!memoryIds.length) return new Map();
    const placeholders = memoryIds.map(() => '?').join(',');
    const statesByMemoryId = new Map<string, MemoryState>();
    for (const row of this.sql.allRows(
      `SELECT event.memory_id, event.state
       FROM memory_state_events event
       JOIN (
         SELECT memory_id, MAX(event_number) AS event_number
         FROM memory_state_events
         WHERE memory_id IN (${placeholders}) AND recorded_at <= ?
         GROUP BY memory_id
       ) latest
         ON latest.memory_id = event.memory_id AND latest.event_number = event.event_number`,
      ...memoryIds,
      atTime,
    )) {
      statesByMemoryId.set(String(row.memory_id), memoryStateSchema.parse(row.state));
    }
    return statesByMemoryId;
  }

  public getMemoriesByRevisionIds(
    revisionIds: string[],
    filters: CandidateFilters,
    includeSourceMetadata = false,
  ): Map<string, MemorySearchRecord> {
    const { atTime } = filters;
    const uniqueRevisionIds = [...new Set(revisionIds)];
    const records = new Map<string, MemorySearchRecord>();
    if (uniqueRevisionIds.length === 0) return records;

    const revisionPlaceholders = uniqueRevisionIds.map(() => '?').join(',');
    // A write may have committed between candidate selection and hydration.
    const eligible = candidateClauses(filters);
    const rows = this.sql.allRows(
      `SELECT ${joinedMemoryColumns}, ${searchRevisionColumns}
       FROM memory_revisions r
       JOIN memories m ON m.id = r.memory_id
       WHERE r.id IN (${revisionPlaceholders}) AND ${eligible.sql}`,
      ...uniqueRevisionIds,
      ...eligible.parameters,
    );
    const matchedRevisionIds = rows.map((row) => String(row.revision_id));
    const relations = this.records.loadRevisionRelations(matchedRevisionIds, includeSourceMetadata);
    const feedbackSummaries = this.records.loadFeedbackSummaries(matchedRevisionIds, atTime);
    const identities = this.records.loadIdentityInfo(rows, atTime);
    const statesByMemoryId = atTime
      ? this.statesAtTime([...new Set(rows.map((row) => String(row.memory_record_id)))], atTime)
      : undefined;
    for (const row of rows) {
      const memoryId = String(row.memory_record_id);
      const historicalState = statesByMemoryId?.get(memoryId);
      if (atTime && !historicalState) continue;
      const record = this.records.searchMemoryFromJoinedRow(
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

  public getMemoriesByIdsAtTime(
    memoryIds: string[],
    atTime: string,
  ): Map<string, MemorySearchRecord> {
    const uniqueMemoryIds = [...new Set(memoryIds)];
    const records = new Map<string, MemorySearchRecord>();
    if (uniqueMemoryIds.length === 0) return records;

    const placeholders = uniqueMemoryIds.map(() => '?').join(',');
    const rows = this.sql.allRows(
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
      tagsByRevisionId: this.records.loadRevisionTags(revisionIds),
      sourcesByRevisionId: new Map(),
    };
    const feedbackSummaries = this.records.loadFeedbackSummaries(revisionIds, atTime);
    const identities = this.records.loadIdentityInfo(rows, atTime);
    const statesByMemoryId = this.statesAtTime(uniqueMemoryIds, atTime);
    for (const row of rows) {
      const memoryId = String(row.memory_record_id);
      const state = statesByMemoryId.get(memoryId);
      if (!state) continue;
      records.set(
        memoryId,
        this.records.searchMemoryFromJoinedRow(
          row,
          relations,
          feedbackSummaries,
          identities,
          state,
        ),
      );
    }
    return records;
  }

  public getHistory(memoryId: string): MemoryRevision[] {
    if (!this.sql.prepare('SELECT 1 FROM memories WHERE id = ?').get(memoryId)) {
      throw new Error(`Memory not found: ${memoryId}`);
    }
    const rows = this.sql.allRows(
      `SELECT *, id AS revision_id FROM memory_revisions
           WHERE memory_id = ? ORDER BY revision_number DESC`,
      memoryId,
    );
    const relations = this.records.loadRevisionRelations(
      rows.map((row) => String(row.revision_id)),
    );
    return rows.map((row) => this.records.revisionFromRow(row, relations));
  }

  public getHistoryPage(
    memoryId: string,
    options: {
      beforeRevisionNumber?: number;
      includeContent: boolean;
      limit: number;
    },
  ): MemoryHistoryPage {
    const memory = this.sql.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    if (!memory) {
      throw new Error(`Memory not found: ${memoryId}`);
    }
    this.spaces.assertSpace(String(memory.space_id));
    const columns = options.includeContent
      ? `id AS revision_id, revision_number, parent_revision_id, title, kind, content_json,
         metadata_json, salience, confidence, observed_at, valid_from, valid_to, expires_at,
         review_after, recorded_at, actor`
      : `id AS revision_id, revision_number, parent_revision_id, title, kind, salience,
         confidence, observed_at, valid_from, valid_to, expires_at, review_after, recorded_at,
         actor`;
    const rows = this.sql.allRows(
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
    const relations = this.records.loadRevisionRelations(
      pageRows.map((row) => String(row.revision_id)),
      options.includeContent,
    );
    return {
      revisions: pageRows.map((row) =>
        this.records.historyRevisionFromRow(row, relations, options.includeContent),
      ),
      hasMore,
    };
  }

  // Read only the revisions already authorized and selected for this result page.
  public preferenceExcerpts(ids: string[], limit: number): Map<string, string> {
    const excerpts = new Map<string, string>();
    for (const row of this.sql.allRows(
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
    const count = Number(
      this.sql.allRows(`SELECT count(*) AS total ${from}`, spaceId)[0]?.total ?? 0,
    );
    const topics: string[] = [];
    if (!rankedIds || count === 0) return { count, topics };
    // Rank before the scan limit so an old matching rule can still surface.
    // Unranked rules fill any remaining slots in most-recent-first order.
    const rank = rankedIds.length
      ? 'COALESCE((SELECT key FROM json_each(?) WHERE value=m.id), 2147483647),'
      : '';
    const omit = shown.length ? `AND m.id NOT IN (${shown.map(() => '?').join(',')})` : '';
    const rows = this.sql.allRows(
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
    const rows = this.sql.allRows(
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
    const tagsByRevisionId = this.records.loadRevisionTags(revisionIds);
    const feedbackSummaries = this.records.loadFeedbackSummaries(revisionIds);
    const identities = this.records.loadIdentityInfo(pageRows);
    const items = pageRows.map((row) => {
      const summary = this.records.summaryMemoryFromJoinedRow(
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
}

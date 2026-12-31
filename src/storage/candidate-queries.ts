import type { SQLInputValue } from 'node:sqlite';
import type { MemoryState, TimeWindow } from '../domain/types.js';
import { flatten } from '../indexing/projector.js';
import type { TemporalSegment } from '../retrieval/temporal.js';
import { transaction } from './sqlite.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import { float32Buffer, normalizeTags, now } from './values.js';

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

export interface CandidateFilters {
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

const CURRENT_VECTOR_INITIAL_K = 100;
const CURRENT_VECTOR_MAX_K = 2_000;

function passageText(
  segment: TemporalSegment,
  spans: Array<{ start: number; end: number }>,
): string {
  const prefix = `${segment.path}:`;
  const prefixIndex = segment.text.indexOf(prefix);
  const prefixEnd = prefixIndex < 0 ? 0 : prefixIndex + prefix.length;
  const bodyStart = prefixEnd + (/^[ \t]*/u.exec(segment.text.slice(prefixEnd))?.[0].length ?? 0);
  const merged: Array<{ start: number; end: number }> = [];
  for (const span of spans.sort((a, b) => a.start - b.start)) {
    const previous = merged.at(-1);
    if (previous && span.start <= previous.end) previous.end = Math.max(previous.end, span.end);
    else merged.push({ ...span });
  }
  if (merged.some((span) => span.start === 0 && span.end === segment.text.length))
    return segment.text;
  return (
    segment.text.slice(0, bodyStart) +
    merged
      .map((span) => segment.text.slice(Math.max(bodyStart, span.start), span.end))
      .join('\n…\n')
  );
}

export type CandidateRequest = { filters: CandidateFilters; limit: number } & (
  | { kind: 'lexical'; query: string }
  | { kind: 'phrase'; query: string }
  | { kind: 'semantic'; vector: ArrayLike<number>; modelProfileId: string }
  | { kind: 'temporal'; query: string; windows: TimeWindow[] }
);

// The writer and the read-only search connection share the same SQL and filters.
export class CandidateQueries {
  public constructor(private readonly sql: SqliteSession) {}

  // A null result means an older database needs its temporal projection backfilled.
  public async queryCandidates(request: CandidateRequest): Promise<RankedSegment[] | null> {
    const { filters, limit } = request;
    if (request.kind === 'temporal')
      return this.queryTemporal(request.query, filters, request.windows, limit);
    if (request.kind === 'phrase') return this.phraseCandidates(request.query, filters, limit);
    return transaction(
      this.sql.database,
      () => {
        switch (request.kind) {
          case 'lexical':
            return this.lexicalCandidates(request.query, filters, limit);
          case 'semantic':
            return this.semanticCandidates(request.vector, filters, limit, request.modelProfileId);
        }
      },
      'DEFERRED',
    );
  }

  public exactCandidates(query: string, filters: CandidateFilters, limit: number): RankedSegment[] {
    const normalized = query.normalize('NFKC').trim();
    if (!normalized) return [];
    const candidates = candidateClauses(filters);
    const rows = this.sql.allRows(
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
    const candidates = candidateClauses(filters);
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
    const rows = this.sql.allRows(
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
      const segments = this.sql.allRows(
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

  public async phraseCandidates(
    query: string,
    filters: CandidateFilters,
    limit: number,
  ): Promise<RankedSegment[]> {
    // Only literal searches inspect original JSON. Load the validator before
    // opening the single-statement SQLite snapshot used by the iterator.
    const { parseJsonValue } = await import('../domain/json.js');
    const phrase = query.trim().replace(/^"([^"]+)"$/u, '$1');
    if (!phrase) return [];
    const pattern = new RegExp(phrase.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&'), 'iu');
    const candidates = candidateClauses(filters);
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
    const rows = this.sql
      .prepare(
        `SELECT m.id AS memory_id, r.id AS revision_id, r.content_json, r.searchable_text
         FROM memories m JOIN memory_revisions r ON r.memory_id = m.id
         WHERE ${candidates.sql} ${phraseFilter} ORDER BY r.recorded_at DESC, r.id`,
      )
      .iterate(...candidates.parameters, ...(prefilter ? [prefilter] : []));
    const matches: RankedSegment[] = [];
    for (const row of rows) {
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
    if (!this.sql.vectorAvailable) return [];
    const vectorBlob = float32Buffer(vector);
    if (filters.atTime || (filters.tags?.length ?? 0) > 0) {
      const candidates = candidateClauses(filters);
      const table = filters.atTime ? 'memory_vectors' : 'memory_current_vectors';
      return this.sql
        .allRows(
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
        )
        .map((row) => ({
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
      nearest = this.sql.allRows(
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
      const candidates = candidateClauses(filters);
      const rows = this.sql.allRows(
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

  public queryTemporal(
    query: string,
    filters: CandidateFilters,
    windows: TimeWindow[],
    limit: number,
    project?: (id: string) => void,
  ): RankedSegment[] | null {
    if (windows.length === 0 || filters.spaceIds?.length === 0) return [];
    const terms = [...new Set(query.normalize('NFKC').match(/[\p{L}\p{N}_-]+/gu) ?? [])];
    if (terms.length === 0) return [];
    const match = terms.map((term) => `"${term.replaceAll('"', '""')}"`).join(' OR ');
    const candidates = candidateClauses(filters);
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
      this.sql.database,
      () => (this.sql.getRow(`${missing} LIMIT 1`, ...candidates.parameters) ? undefined : read()),
      'DEFERRED',
    );
    if (projected !== undefined) return projected;
    if (!project) return null;
    return transaction(this.sql.database, () => {
      for (const row of this.sql.allRows(missing, ...candidates.parameters)) {
        project(String(row.revision_id));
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
    const rankedRows = this.sql.allRows(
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
      const datedRows = this.sql.allRows(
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
      const anchors = this.sql.allRows(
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
}

export function candidateClauses(filters: CandidateFilters, revisionAlias = 'r'): CandidateClauses {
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

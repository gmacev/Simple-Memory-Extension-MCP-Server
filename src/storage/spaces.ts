import { createHash, randomUUID } from 'node:crypto';
import type { SQLInputValue } from 'node:sqlite';
import * as z from 'zod/v4';
import { stableStringify } from '../domain/json.js';
import type {
  JsonObject,
  SpaceListFilters,
  SpaceListPage,
  SpaceRecord,
  SpaceState,
} from '../domain/types.js';
import { compileSchema } from '../validation.js';
import { parseObject } from './row-schemas.js';
import { transaction } from './sqlite.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import { now, optionalString } from './values.js';

const spaceCursorSchema = compileSchema(
  z.object({
    rank: z.number().int().min(0),
    name: z.string(),
    id: z.string(),
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
  }),
);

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

export class Spaces {
  public constructor(private readonly sql: SqliteSession) {}

  public ensureDefaultSpace(): void {
    this.sql.database
      .prepare(
        `INSERT INTO spaces(id, name, description, metadata_json, created_at)
         VALUES ('default', 'Global', 'Broadly applicable preferences, working norms, and durable context shared across projects and domains. Context-specific information belongs in its own space.', '{}', ?)
         ON CONFLICT(id) DO UPDATE SET
           name = excluded.name,
           description = excluded.description`,
      )
      .run(now());
  }

  public createSpace(input: {
    id?: string;
    name: string;
    description?: string;
    metadata?: JsonObject;
  }): Row {
    const id = input.id?.trim() || randomUUID();
    const existing = this.sql.getRow('SELECT deleted_at FROM spaces WHERE id = ?', id);
    if (existing) {
      if (existing.deleted_at !== null) {
        throw new Error(`Memory space ${id} is deleted; restore it instead of recreating it`);
      }
      throw new Error(`Memory space already exists: ${id}`);
    }
    const createdAt = now();
    this.sql.database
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

  public spaceFromRow(row: Row, includeMetadata = true): SpaceRecord {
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
    const rows = this.sql.allRows(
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
    const row = this.sql.getRow('SELECT deleted_at FROM spaces WHERE id = ?', spaceId);
    if (!row) return null;
    return row.deleted_at === null ? 'active' : 'deleted';
  }

  public deleteSpace(spaceId: string): SpaceRecord {
    if (spaceId === 'default') throw new Error('The default memory space cannot be deleted');
    const existing = this.sql.getRow('SELECT * FROM spaces WHERE id = ?', spaceId);
    if (!existing) throw new Error(`Memory space not found: ${spaceId}`);
    if (existing.deleted_at !== null) return this.spaceFromRow(existing);
    transaction(this.sql.database, () => {
      this.sql.database
        .prepare('UPDATE spaces SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL')
        .run(now(), spaceId);
      this.updateCurrentVectorState('space', spaceId);
    });
    return this.spaceFromRow(this.sql.requireRow('SELECT * FROM spaces WHERE id = ?', spaceId));
  }

  public restoreSpace(spaceId: string): SpaceRecord {
    const existing = this.sql.getRow('SELECT * FROM spaces WHERE id = ?', spaceId);
    if (!existing) throw new Error(`Memory space not found: ${spaceId}`);
    if (existing.deleted_at === null) return this.spaceFromRow(existing);
    transaction(this.sql.database, () => {
      this.sql.database
        .prepare('UPDATE spaces SET deleted_at = NULL WHERE id = ? AND deleted_at IS NOT NULL')
        .run(spaceId);
      this.updateCurrentVectorState('space', spaceId);
    });
    return this.spaceFromRow(this.sql.requireRow('SELECT * FROM spaces WHERE id = ?', spaceId));
  }

  // Read both visibility fields inside the caller's transaction. Keyed vec0
  // updates leave historical vectors intact and ignore not-yet-indexed segments.
  public updateCurrentVectorState(scope: 'memory' | 'space', id: string): void {
    if (!this.sql.vectorAvailable) return;
    const filter = scope === 'memory' ? 'm.id' : 'm.space_id';
    const segments = this.sql.prepare(
      `SELECT s.id, m.state, p.deleted_at FROM memories m
       JOIN spaces p ON p.id = m.space_id
       JOIN memory_segments s ON s.revision_id = m.current_revision_id
       WHERE ${filter} = ?`,
    );
    const update = this.sql.prepare(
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

  public assertSpace(spaceId: string): void {
    if (
      !this.sql.database
        .prepare('SELECT 1 FROM spaces WHERE id = ? AND deleted_at IS NULL')
        .get(spaceId)
    ) {
      throw new Error(`Memory space not found or deleted: ${spaceId}`);
    }
  }

  public memorySpaceId(memoryId: string): string | null {
    const row = this.sql.getRow('SELECT space_id FROM memories WHERE id = ?', memoryId);
    return row ? String(row.space_id) : null;
  }
}

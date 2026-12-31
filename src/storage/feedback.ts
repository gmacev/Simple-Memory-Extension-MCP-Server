import { createHash, randomUUID } from 'node:crypto';
import type { SQLInputValue } from 'node:sqlite';
import * as z from 'zod/v4';
import { stableStringify } from '../domain/json.js';
import type {
  MemoryFeedback,
  MemoryFeedbackInput,
  MemoryFeedbackListFilters,
  MemoryFeedbackListPage,
} from '../domain/types.js';
import { compileSchema } from '../validation.js';
import type { RecordMappers } from './record-mappers.js';
import {
  contentFeedbackSignalSchema,
  feedbackActorTypeSchema,
  feedbackScopeSchema,
  retrievalFeedbackSignalSchema,
} from './row-schemas.js';
import { transaction } from './sqlite.js';
import type { SqliteSession } from './sqlite-session.js';
import { now, optionalString } from './values.js';

const feedbackCursorSchema = compileSchema(z.object({ createdAt: z.string(), id: z.string() }));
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

export class Feedback {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly records: RecordMappers,
  ) {}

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

    return transaction(this.sql.database, (): MemoryFeedback => {
      const existing = idempotencyKey
        ? this.sql.getRow(
            'SELECT * FROM memory_feedback WHERE memory_id = ? AND idempotency_key = ?',
            input.memoryId,
            idempotencyKey,
          )
        : undefined;
      const memory = this.sql.getRow(
        'SELECT current_revision_id FROM memories WHERE id = ?',
        input.memoryId,
      );
      if (!memory) throw new Error(`Memory not found: ${input.memoryId}`);
      const existingRevisionId = existing ? optionalString(existing.revision_id) : null;
      const revisionId =
        input.revisionId ?? existingRevisionId ?? String(memory.current_revision_id);
      if (
        !this.sql.getRow(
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
        return this.records.feedbackFromRow(existing);
      }

      const id = randomUUID();
      const createdAt = now();
      this.sql.database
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
      return this.records.feedbackFromRow(
        this.sql.requireRow('SELECT * FROM memory_feedback WHERE id = ?', id),
      );
    });
  }

  public listFeedback(filters: MemoryFeedbackListFilters): MemoryFeedbackListPage {
    if (!this.sql.getRow('SELECT 1 FROM memories WHERE id = ?', filters.memoryId)) {
      throw new Error(`Memory not found: ${filters.memoryId}`);
    }
    if (
      filters.revisionId &&
      !this.sql.getRow(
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
    const rows = this.sql.allRows(
      `SELECT * FROM memory_feedback WHERE ${clauses.join(' AND ')}
       ORDER BY created_at DESC, id DESC LIMIT ?`,
      ...parameters,
    );
    const hasMore = rows.length > limit;
    const pageRows = rows.slice(0, limit);
    const last = pageRows.at(-1);
    return {
      items: pageRows.map((row) => this.records.feedbackFromRow(row)),
      nextCursor:
        hasMore && last ? encodeFeedbackCursor(String(last.created_at), String(last.id)) : null,
    };
  }
}

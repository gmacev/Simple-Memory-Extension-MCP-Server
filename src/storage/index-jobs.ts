import { randomUUID } from 'node:crypto';
import type { SQLInputValue } from 'node:sqlite';
import type { AppConfig } from '../config.js';
import type { IndexStatus } from '../domain/types.js';
import { serverLeaseEnded } from '../operations/database-runtime.js';
import { configuredEmbeddingProfile, embeddingProfileId } from './embedding-profile.js';
import type { IndexStorage } from './index-storage.js';
import { transaction } from './sqlite.js';
import type { SqliteSession } from './sqlite-session.js';
import { now, optionalString } from './values.js';

// Keep lexical results available while the ordinary queue retries transient inference failures.
const RETRYABLE_INDEX_JOB = `embedding_generation_id IS NULL AND attempts < 3 AND (
  error GLOB 'InferenceQueueTimeoutError:*' OR error GLOB 'InferenceExecutionTimeoutError:*'
  OR error GLOB 'InferenceCapacityError:*'
)`;
const INDEX_JOB_DUE = `status = 'pending' AND (error IS NULL OR (? AND
  julianday(updated_at) + (CASE WHEN attempts <= 1 THEN 30 ELSE 120 END) / 86400.0 <= julianday('now')))`;

export interface ClaimedIndexJob {
  id: string;
  revisionId: string;
  embeddingGenerationId: string | null;
}

// Revision writes and bulk reindexing own the surrounding transaction.
export function insertPendingIndexJob(
  sql: SqliteSession,
  revisionId: string,
  timestamp: string,
): void {
  sql
    .prepare(
      `INSERT INTO index_jobs(id, revision_id, status, attempts, created_at, updated_at)
       VALUES (?, ?, 'pending', 0, ?, ?)`,
    )
    .run(randomUUID(), revisionId, timestamp, timestamp);
}

export class IndexJobs {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly indexing: IndexStorage,
    private readonly config: AppConfig,
    private readonly claimOwner: string | null,
  ) {}

  public queueAllCurrentForReindex(): number {
    const rows = this.sql.allRows(
      `SELECT memory.current_revision_id
       FROM memories memory
       JOIN spaces space ON space.id = memory.space_id AND space.deleted_at IS NULL
       WHERE memory.state != 'deleted'`,
    );
    const timestamp = now();
    let queued = 0;
    transaction(this.sql.database, () => {
      const mark = this.sql.prepare(
        "UPDATE memories SET index_status = 'pending' WHERE current_revision_id = ?",
      );
      for (const row of rows) {
        const revisionId = String(row.current_revision_id);
        const existing = this.sql.getRow(
          "SELECT 1 FROM index_jobs WHERE revision_id = ? AND status IN ('pending', 'running')",
          revisionId,
        );
        if (existing) continue;
        insertPendingIndexJob(this.sql, revisionId, timestamp);
        mark.run(revisionId);
        queued += 1;
      }
    });
    return queued;
  }

  public retryLexicalIndexJobs(revisionId?: string): void {
    this.sql
      .prepare(
        `UPDATE index_jobs SET status = 'pending'
       WHERE id IN (
         SELECT (SELECT id FROM index_jobs WHERE revision_id = m.current_revision_id
                 AND embedding_generation_id IS NULL ORDER BY created_at DESC, rowid DESC LIMIT 1)
         FROM memories m WHERE m.index_status = 'lexical-only' AND m.state != 'deleted'
         ${revisionId ? 'AND m.current_revision_id = ?' : ''}
       ) AND status = 'complete' AND ${RETRYABLE_INDEX_JOB}`,
      )
      .run(...(revisionId ? [revisionId] : []));
  }

  public markIndexStatus(
    revisionId: string,
    status: IndexStatus,
    error?: string,
    claimedJob?: { id: string; status?: 'complete' | 'failed' },
    requireActiveProfile = false,
  ): void {
    const timestamp = now();
    transaction(this.sql.database, () => {
      if (requireActiveProfile && !this.indexing.acceptsEmbeddingProfile()) {
        this.deferIndexJob(revisionId);
        return;
      }
      this.sql.database
        .prepare(
          `UPDATE memories SET index_status = ?, updated_at = updated_at
           WHERE current_revision_id = ?`,
        )
        .run(status, revisionId);
      const jobStatus =
        claimedJob?.status ??
        (status === 'ready' || status === 'lexical-only' ? 'complete' : 'failed');
      if (claimedJob) {
        this.sql.database
          .prepare(
            `UPDATE index_jobs SET status = ?, error = ?, updated_at = ?
             WHERE id = ? AND status IN ('pending', 'running')`,
          )
          .run(jobStatus, error ?? null, timestamp, claimedJob.id);
      } else {
        this.sql.database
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

  public deferIndexJob(revisionId: string): void {
    this.sql
      .prepare(
        `UPDATE index_jobs SET status = 'pending', claim_owner = NULL, error = NULL, updated_at = ?
       WHERE revision_id = ? AND status = 'running' AND embedding_generation_id IS NULL`,
      )
      .run(now(), revisionId);
  }

  public get canRetryEmbeddings(): boolean {
    return this.config.modelsEnabled && this.sql.vectorAvailable;
  }

  public recoverExpiredIndexJobs(): void {
    // Older builds do not record ownership. Only those jobs expire by age.
    const owners = this.sql.allRows(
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
      this.sql
        .prepare(
          `UPDATE index_jobs SET status = 'pending', claim_owner = NULL, updated_at = ?
         WHERE status = 'running' AND claim_owner IS ?
         AND (claim_owner IS NOT NULL OR julianday(updated_at) < julianday('now', '-15 minutes'))`,
        )
        .run(now(), owner === null ? null : String(owner));
    }
  }

  public hasPendingIndexJobs(): boolean {
    return Boolean(
      this.sql.getRow(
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
      this.sql.database
        .prepare(
          `UPDATE index_jobs
         SET status = 'running', attempts = attempts + 1, error = NULL, updated_at = ?, claim_owner = ?
         WHERE revision_id = ? AND status = 'pending' AND embedding_generation_id IS NULL`,
        )
        .run(now(), this.claimOwner, revisionId).changes === 1
    );
  }

  public failClaimedIndexJob(jobId: string, error: string): void {
    this.sql.database
      .prepare(
        `UPDATE index_jobs SET status = 'failed', error = ?, updated_at = ?
         WHERE id = ? AND status = 'running'`,
      )
      .run(error, now(), jobId);
  }

  public releaseClaimedIndexJob(jobId: string): void {
    this.sql
      .prepare(
        "UPDATE index_jobs SET status = 'pending', claim_owner = NULL, updated_at = ? WHERE id = ? AND status = 'running'",
      )
      .run(now(), jobId);
  }

  public claimNextPendingRevision(
    createdBefore?: string,
    options: { embeddingGenerationId?: string; includeEmbeddingGenerations?: boolean } = {},
  ): ClaimedIndexJob | null {
    return transaction(this.sql.database, () => {
      const generationFilter = options.embeddingGenerationId
        ? ' AND embedding_generation_id = ?'
        : options.includeEmbeddingGenerations === false
          ? ' AND embedding_generation_id IS NULL'
          : '';
      const parameters: SQLInputValue[] = [];
      if (createdBefore) parameters.push(createdBefore);
      if (options.embeddingGenerationId) parameters.push(options.embeddingGenerationId);
      const job = this.sql.getRow(
        `SELECT id, revision_id, embedding_generation_id FROM index_jobs
         WHERE ${INDEX_JOB_DUE}${createdBefore ? ' AND created_at <= ?' : ''}${generationFilter}
         ORDER BY created_at, id LIMIT 1`,
        Number(this.canRetryEmbeddings),
        ...parameters,
      );
      if (!job) return null;
      const claimed = this.sql.database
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
}

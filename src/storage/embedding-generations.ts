import { randomUUID } from 'node:crypto';
import {
  type EmbeddingGenerationProgress,
  type EmbeddingIndexProfile,
  embeddingProfileId,
} from './embedding-profile.js';
import type { IndexJobs } from './index-jobs.js';
import type { IndexStorage } from './index-storage.js';
import { generationStatusSchema } from './row-schemas.js';
import { transaction } from './sqlite.js';
import type { SqliteSession } from './sqlite-session.js';
import { now } from './values.js';

export class EmbeddingGenerations {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly jobs: IndexJobs,
    private readonly indexing: IndexStorage,
  ) {}

  public embeddingGenerationProgress(
    profile: EmbeddingIndexProfile,
  ): EmbeddingGenerationProgress | null {
    const id = embeddingProfileId(profile);
    const generation = this.sql.getRow(
      'SELECT status, is_current FROM embedding_index_generations WHERE id = ?',
      id,
    );
    if (!generation) return null;
    const counts = this.sql.requireRow(
      `SELECT COUNT(*) AS total,
              SUM(CASE WHEN status = 'complete' THEN 1 ELSE 0 END) AS completed,
              SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
              SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running,
              SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed
       FROM index_jobs WHERE embedding_generation_id = ?`,
      id,
    );
    const status = generationStatusSchema.parse(generation.status);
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
    if (!this.sql.vectorAvailable) {
      throw new Error('sqlite-vec is unavailable; the semantic index cannot be rebuilt');
    }
    const id = embeddingProfileId(profile);
    const existing = this.sql.getRow(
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
    this.jobs.recoverExpiredIndexJobs();
    const resumesCurrentGeneration = existing != null && Number(existing.is_current) === 1;
    const cutoff = resumesCurrentGeneration ? String(existing.revision_cutoff) : timestamp;
    transaction(this.sql.database, () => {
      if (!existing) {
        this.sql.database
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
        this.sql.prepare('DELETE FROM index_jobs WHERE embedding_generation_id = ?').run(id);
        this.sql.database
          .prepare(
            `UPDATE embedding_index_generations
             SET status = 'pending', revision_cutoff = ?, vectors_reset_at = NULL,
                 completed_at = NULL, error = NULL, updated_at = ?
             WHERE id = ?`,
          )
          .run(cutoff, timestamp, id);
      }

      this.sql.database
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
      this.sql.database
        .prepare('UPDATE embedding_index_generations SET is_current = 1 WHERE id = ?')
        .run(id);
      this.sql.database
        .prepare(
          `UPDATE index_jobs
           SET status = 'failed', error = 'Superseded by a newer embedding profile', updated_at = ?
           WHERE embedding_generation_id != ? AND status IN ('pending', 'running')`,
        )
        .run(timestamp, id);

      if (!resumesCurrentGeneration || !existing?.vectors_reset_at) {
        this.sql.database.exec('DROP TABLE IF EXISTS memory_current_vectors');
        this.sql.database.exec('DROP TABLE IF EXISTS memory_vectors');
        this.indexing.ensureVectorTables();
        this.sql.prepare('UPDATE memory_segments SET model_profile_id = NULL').run();
        this.sql.database
          .prepare(
            `UPDATE memories SET index_status = 'pending'
             WHERE current_revision_id IN (
               SELECT id FROM memory_revisions WHERE recorded_at <= ?
             )`,
          )
          .run(cutoff);
        this.sql.database
          .prepare(
            `UPDATE index_jobs
             SET status = 'failed', error = 'Superseded by embedding index rebuild', updated_at = ?
             WHERE embedding_generation_id IS NULL AND status IN ('pending', 'running')`,
          )
          .run(timestamp);
        this.sql.database
          .prepare(
            `UPDATE embedding_index_generations
             SET vectors_reset_at = ?, updated_at = ? WHERE id = ?`,
          )
          .run(timestamp, timestamp, id);
      }

      const revisions = this.sql.allRows(
        'SELECT id FROM memory_revisions WHERE recorded_at <= ? ORDER BY recorded_at, id',
        cutoff,
      );
      const insert = this.sql.prepare(
        `INSERT OR IGNORE INTO index_jobs(
           id, revision_id, status, attempts, created_at, updated_at, embedding_generation_id
         ) VALUES (?, ?, 'pending', 0, ?, ?, ?)`,
      );
      for (const revision of revisions) {
        insert.run(randomUUID(), String(revision.id), timestamp, timestamp, id);
      }
      this.sql.database
        .prepare(
          `UPDATE index_jobs
           SET status = 'pending', error = NULL, updated_at = ?
           WHERE embedding_generation_id = ? AND (status = 'failed' OR (status = 'running' AND claim_owner IS NULL))`,
        )
        .run(timestamp, id);
      this.sql.database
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
      this.sql.database
        .prepare(
          `UPDATE embedding_index_generations
           SET status = 'complete', completed_at = ?, error = NULL, updated_at = ? WHERE id = ?`,
        )
        .run(timestamp, timestamp, id);
    } else {
      this.sql.database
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
      this.sql.database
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
}

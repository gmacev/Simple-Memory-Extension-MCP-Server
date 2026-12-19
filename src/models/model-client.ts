import { createHash, type Hash } from 'node:crypto';
import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import type { Logger } from '../logger.js';
import { compileSchema } from '../validation.js';
import {
  type EmbeddingVector,
  InferenceScheduler,
  type InferenceSchedulerSnapshot,
} from './inference-scheduler.js';
import type { ManagedModelRuntime } from './managed-runtime.js';
import { ModelWorkerTransport } from './worker-transport.js';

const modelHealthSchema = compileSchema(
  z.object({
    status: z.string(),
    pid: z.number().int(),
    embedding_model: z.string(),
    embedding_revision: z.string(),
    reranker_model: z.string(),
    reranker_revision: z.string(),
    query_instruction_hash: z.string(),
    rerank_instruction_hash: z.string(),
    device: z.string(),
    device_name: z.string(),
    torch_version: z.string(),
    torch_cuda_version: z.string().nullable(),
    embedding_dimension: z.number().int().nullable(),
    embedding_loaded: z.boolean(),
    reranker_loaded: z.boolean(),
  }),
);

export type ModelHealth = z.infer<typeof modelHealthSchema>;
export type EmbeddingModelProfile = Pick<
  ModelHealth,
  'embedding_dimension' | 'embedding_model' | 'embedding_revision' | 'query_instruction_hash'
>;

const QUERY_EMBEDDING_CACHE_LIMIT = 128;
const RERANK_CACHE_LIMIT = 4_096;

interface RerankProfile {
  rerankerModel: string;
  rerankerRevision: string;
  instructionHash: string;
}

function pushFramedComponent(hash: Hash, value: string): void {
  const bytes = Buffer.from(value, 'utf8');
  hash.update(`${bytes.length}:`, 'utf8');
  hash.update(bytes);
}

function rerankCacheKey(query: string, document: string, profile: RerankProfile): string {
  const hash = createHash('sha256');
  pushFramedComponent(hash, 'pair-v1');
  pushFramedComponent(hash, profile.rerankerModel);
  pushFramedComponent(hash, profile.rerankerRevision);
  pushFramedComponent(hash, profile.instructionHash);
  pushFramedComponent(hash, query);
  pushFramedComponent(hash, document);
  return hash.digest('hex');
}

export class ModelClient {
  private readonly transport: ModelWorkerTransport;
  private readonly scheduler: InferenceScheduler;
  private embeddingProfilePromise: Promise<EmbeddingModelProfile> | null = null;
  private rerankProfilePromise: Promise<RerankProfile> | null = null;
  private readonly queryEmbeddingCache = new Map<string, Promise<EmbeddingVector>>();
  private readonly rerankCache = new Map<string, Promise<number>>();

  public constructor(
    config: AppConfig,
    logger: Logger,
    forwardWorkerStderr = false,
    runtime: ManagedModelRuntime | null = null,
  ) {
    this.transport = new ModelWorkerTransport(config, logger, forwardWorkerStderr, runtime);
    this.scheduler = new InferenceScheduler(config, this.transport, logger);
  }

  public preloadImports(): void {
    // Python imports the runtime before reading stdin. Leave the scheduler free
    // for the first real request and keep model weights lazy.
    this.transport.ensureStarted();
  }

  public get processStarts(): number {
    return this.transport.processStarts;
  }

  public get launcherPid(): number | null {
    return this.transport.launcherPid;
  }

  public get workerPid(): number | null {
    return this.transport.workerPid;
  }

  public async health(): Promise<ModelHealth> {
    const health = modelHealthSchema.parse(await this.scheduler.raw('health'));
    this.transport.reportWorkerPid(health.pid);
    return health;
  }

  public embeddingProfile(): Promise<EmbeddingModelProfile> {
    if (this.embeddingProfilePromise) return this.embeddingProfilePromise;
    const pending = this.health().then((health) => {
      if (health.embedding_dimension === null) {
        throw new Error('Embedding model profile is unavailable before the model is loaded');
      }
      return {
        embedding_dimension: health.embedding_dimension,
        embedding_model: health.embedding_model,
        embedding_revision: health.embedding_revision,
        query_instruction_hash: health.query_instruction_hash,
      };
    });
    this.embeddingProfilePromise = pending;
    void pending.catch(() => {
      if (this.embeddingProfilePromise === pending) this.embeddingProfilePromise = null;
    });
    return pending;
  }

  public embedDocuments(texts: string[]): Promise<EmbeddingVector[]> {
    return this.scheduler.embedDocuments(texts);
  }

  public countTokens(texts: string[]): Promise<number[]> {
    return this.scheduler.countTokens(texts);
  }

  public embedQuery(text: string): Promise<EmbeddingVector> {
    const key = createHash('sha256').update(text, 'utf8').digest('hex');
    const cached = this.queryEmbeddingCache.get(key);
    if (cached) {
      this.queryEmbeddingCache.delete(key);
      this.queryEmbeddingCache.set(key, cached);
      return cached;
    }
    const pending = this.scheduler.embedQuery(text);
    this.queryEmbeddingCache.set(key, pending);
    void pending.catch(() => {
      if (this.queryEmbeddingCache.get(key) === pending) this.queryEmbeddingCache.delete(key);
    });
    while (this.queryEmbeddingCache.size > QUERY_EMBEDDING_CACHE_LIMIT) {
      const oldest = this.queryEmbeddingCache.keys().next();
      if (oldest.done) break;
      this.queryEmbeddingCache.delete(oldest.value);
    }
    return pending;
  }

  public rerank(query: string, documents: string[]): Promise<number[]> {
    if (documents.length === 0) return Promise.resolve([]);
    return this.withRerankProfile().then(
      (profile) => this.cachedRerank(query, documents, profile),
      () => this.scheduler.rerank(query, documents),
    );
  }

  private withRerankProfile(): Promise<RerankProfile> {
    if (this.rerankProfilePromise) return this.rerankProfilePromise;
    const pending = this.health().then((health) => ({
      rerankerModel: health.reranker_model,
      rerankerRevision: health.reranker_revision,
      instructionHash: health.rerank_instruction_hash,
    }));
    this.rerankProfilePromise = pending;
    void pending.catch(() => {
      if (this.rerankProfilePromise === pending) this.rerankProfilePromise = null;
    });
    return pending;
  }

  private cachedRerank(
    query: string,
    documents: string[],
    profile: RerankProfile,
  ): Promise<number[]> {
    const keys = documents.map((document) => rerankCacheKey(query, document, profile));
    const scores = new Map<string, Promise<number>>();
    const missing = new Map<string, string>();
    documents.forEach((document, index) => {
      const key = keys[index];
      if (key === undefined || scores.has(key) || missing.has(key)) return;
      const cached = this.rerankCache.get(key);
      if (cached) {
        this.rerankCache.delete(key);
        this.rerankCache.set(key, cached);
        scores.set(key, cached);
      } else {
        missing.set(key, document);
      }
    });
    if (missing.size > 0) {
      const pending = this.scheduler.rerank(query, [...missing.values()]);
      [...missing.keys()].forEach((key, index) => {
        const score = pending.then((values) => {
          const value = values[index];
          if (value === undefined) throw new Error('Reranking score is missing');
          return value;
        });
        scores.set(key, score);
        this.rerankCache.set(key, score);
        void score.catch(() => {
          if (this.rerankCache.get(key) === score) this.rerankCache.delete(key);
        });
      });
    }
    while (this.rerankCache.size > RERANK_CACHE_LIMIT) {
      const oldest = this.rerankCache.keys().next();
      if (oldest.done) break;
      this.rerankCache.delete(oldest.value);
    }
    return Promise.all(
      keys.map((key) => {
        const score = scores.get(key);
        if (!score) throw new Error('Reranking cache mapping is missing');
        return score;
      }),
    );
  }

  public schedulerStatus(): InferenceSchedulerSnapshot {
    return this.scheduler.snapshot();
  }

  public stop(): Promise<void> {
    return this.scheduler.stop();
  }
}

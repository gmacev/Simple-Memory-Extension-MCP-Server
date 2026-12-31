import { createHash } from 'node:crypto';
import * as z from 'zod/v4';
import type { AppConfig } from '../config.js';
import type {
  MemoryLinkDirection,
  MemoryTraversalEntry,
  MemoryTraversalOptions,
  MemoryTraversalPage,
} from '../domain/types.js';
import type { Logger } from '../logger.js';
import type { ModelReadiness } from '../models/managed-runtime.js';
import type { ModelClient } from '../models/model-client.js';
import type { MemoryStore } from '../storage/memory-store.js';
import { compileSchema } from '../validation.js';

const traversalCursorSchema = compileSchema(
  z.object({
    offset: z.number().int().min(1).max(10_000),
    atTime: z.string(),
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
  }),
);

const DEFAULT_TRAVERSAL_LIMIT = 20;
const MAX_TRAVERSAL_LIMIT = 200;
const MAX_TRAVERSAL_OFFSET = 10_000;
const RANKED_TRAVERSAL_CANDIDATES = 500;

function decodeTraversalCursor(cursor: string): z.infer<typeof traversalCursorSchema> {
  try {
    return traversalCursorSchema.parse(
      JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')),
    );
  } catch {
    throw new Error('Invalid memory traversal cursor');
  }
}

function encodeTraversalCursor(offset: number, atTime: string, fingerprint: string): string {
  return Buffer.from(JSON.stringify({ offset, atTime, fingerprint }), 'utf8').toString('base64url');
}

function traversalFingerprint(options: {
  memoryId: string;
  maxDepth: number;
  relations: string[];
  direction: MemoryLinkDirection;
  query: string | undefined;
  readableSpaceIds: string[] | undefined;
}): string {
  return createHash('sha256').update(JSON.stringify(options), 'utf8').digest('hex');
}

function traversalScorer(query: string) {
  const normalizedQuery = query.toLocaleLowerCase();
  const queryTerms = [...new Set(normalizedQuery.match(/[\p{L}\p{N}]+/gu) ?? [])];
  return (entry: MemoryTraversalEntry) => {
    const text = entry.memory.revision.searchableText.toLocaleLowerCase();
    const matchingTerms = queryTerms.filter((term) => text.includes(term)).length;
    const overlap = queryTerms.length > 0 ? matchingTerms / queryTerms.length : 0;
    const exact = text.includes(normalizedQuery) ? 1 : 0;
    const distance = 1 / (entry.depth + 1);
    const salience = entry.memory.revision.salience ?? 0.5;
    const confidence = entry.memory.revision.confidence ?? 0.5;
    return exact * 0.35 + overlap * 0.4 + distance * 0.15 + salience * 0.05 + confidence * 0.05;
  };
}

function compareRelevance(left: MemoryTraversalEntry, right: MemoryTraversalEntry): number {
  return (
    (right.relevanceScore ?? 0) - (left.relevanceScore ?? 0) ||
    left.depth - right.depth ||
    left.memory.id.localeCompare(right.memory.id)
  );
}

function traversalRerankDocument(entry: MemoryTraversalEntry): string {
  const relations = entry.path.map((step) => step.link.relation).join(' -> ');
  const path = relations ? `Relationship path: ${relations}\n` : '';
  return `${path}${entry.memory.revision.searchableText}`.slice(0, 16_000);
}

export class MemoryTraversal {
  public constructor(
    private readonly config: AppConfig,
    private readonly store: MemoryStore,
    private readonly models: ModelClient,
    private readonly logger: Logger,
    private readonly modelRuntime: ModelReadiness | null = null,
  ) {}

  public async traverse(options: MemoryTraversalOptions): Promise<MemoryTraversalPage> {
    const cursor = options.cursor ? decodeTraversalCursor(options.cursor) : undefined;
    const maxDepth = Math.max(0, Math.min(options.maxDepth ?? 2, 5));
    const limit = Math.max(
      1,
      Math.min(options.limit ?? DEFAULT_TRAVERSAL_LIMIT, MAX_TRAVERSAL_LIMIT),
    );
    const relations = [
      ...new Set(
        (options.relations ?? [])
          .map((relation) => relation.trim().toLocaleLowerCase())
          .filter(Boolean),
      ),
    ].sort();
    const direction = options.direction ?? 'both';
    const query = options.query?.trim() || undefined;
    const atTime = options.atTime ?? cursor?.atTime ?? new Date().toISOString();
    if (cursor && options.atTime && options.atTime !== cursor.atTime) {
      throw new Error('memory_traverse atTime must remain unchanged while using a cursor');
    }
    const fingerprint = traversalFingerprint({
      memoryId: options.memoryId,
      maxDepth,
      relations,
      direction,
      query,
      readableSpaceIds: options.readableSpaceIds?.toSorted(),
    });
    if (cursor && cursor.fingerprint !== fingerprint) {
      throw new Error('memory_traverse filters must remain unchanged while using a cursor');
    }
    const offset = cursor?.offset ?? 0;
    const requestedResults = query
      ? RANKED_TRAVERSAL_CANDIDATES + 1
      : Math.min(offset + limit + 1, MAX_TRAVERSAL_OFFSET + 1);
    const traversed = this.store.traverseCandidates({
      memoryId: options.memoryId,
      maxDepth,
      atTime,
      relations,
      direction,
      maxResults: requestedResults,
      ...(options.readableSpaceIds !== undefined
        ? { readableSpaceIds: options.readableSpaceIds }
        : {}),
    });
    let degraded = false;
    let degradationReason: string | undefined;
    let candidates = query
      ? traversed.items.slice(0, RANKED_TRAVERSAL_CANDIDATES)
      : traversed.items;
    const exceededRankedCandidateLimit = Boolean(
      query && (traversed.items.length > RANKED_TRAVERSAL_CANDIDATES || traversed.truncated),
    );

    if (query) {
      const root = candidates.find((entry) => entry.depth === 0);
      const connected = candidates.filter((entry) => entry.depth > 0);
      const score = traversalScorer(query);
      for (const entry of candidates) {
        entry.relevanceScore = score(entry);
      }
      const rerankSet = [...connected]
        .sort(compareRelevance)
        .slice(0, this.config.rerankCandidates);
      if (rerankSet.length > 0) {
        try {
          if (!this.config.modelsEnabled) throw new Error('Model inference is disabled');
          this.modelRuntime?.requireReady();
          const scores = await this.models.rerank(query, rerankSet.map(traversalRerankDocument));
          rerankSet.forEach((entry, index) => {
            const rerankerScore = scores[index];
            if (rerankerScore === undefined) return;
            entry.rerankerScore = rerankerScore;
            entry.relevanceScore = (entry.relevanceScore ?? 0) * 0.4 + rerankerScore * 0.6;
          });
        } catch (error) {
          degraded = true;
          degradationReason = `Graph reranking unavailable: ${String(error)}`;
          this.logger.warn('Graph traversal degraded to lexical ranking', {
            error: String(error),
          });
        }
      }
      connected.sort(compareRelevance);
      candidates = root ? [root, ...connected] : connected;
      for (const entry of candidates) {
        if (entry.relevanceScore !== undefined) {
          entry.relevanceScore = Math.round(entry.relevanceScore * 1_000_000) / 1_000_000;
        }
        if (entry.rerankerScore !== undefined) {
          entry.rerankerScore = Math.round(entry.rerankerScore * 1_000_000) / 1_000_000;
        }
      }
    }

    const items = candidates.slice(offset, offset + limit);
    const consumed = offset + items.length;
    const hasMore =
      items.length > 0 &&
      consumed < MAX_TRAVERSAL_OFFSET &&
      (consumed < candidates.length || traversed.truncated);
    const page: MemoryTraversalPage = {
      items,
      nextCursor: hasMore ? encodeTraversalCursor(consumed, atTime, fingerprint) : null,
      truncated: hasMore || traversed.truncated || exceededRankedCandidateLimit,
      atTime,
      degraded,
    };
    if (query) page.query = query;
    if (degradationReason) page.degradationReason = degradationReason;
    return page;
  }
}

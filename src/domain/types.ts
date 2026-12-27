export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };

export type SpaceState = 'active' | 'deleted';

export interface SpaceRecord {
  id: string;
  name: string;
  description: string | null;
  metadata: JsonObject;
  createdAt: string;
  deletedAt: string | null;
}

export interface SpaceListFilters {
  spaceIds?: string[];
  id?: string;
  query?: string;
  state?: SpaceState;
  includeMetadata?: boolean;
  limit?: number;
  cursor?: string;
}

export interface SpaceListPage {
  items: SpaceRecord[];
  nextCursor: string | null;
}

export type MemoryState = 'active' | 'archived' | 'deleted';
export type IndexStatus = 'pending' | 'ready' | 'lexical-only' | 'failed';
export type FeedbackScope = 'content' | 'retrieval';
export type StoredFeedbackScope = FeedbackScope | 'legacy';
export type ContentFeedbackSignal = 'verified' | 'correct' | 'incorrect' | 'stale' | 'contradicted';
export type RetrievalFeedbackSignal = 'relevant' | 'irrelevant' | 'helpful' | 'not_helpful';
export type FeedbackSignal = ContentFeedbackSignal | RetrievalFeedbackSignal;
export type FeedbackActorType = 'user' | 'agent' | 'system' | 'external';
export type FeedbackStatus = 'unreviewed' | 'supported' | 'verified' | 'needs-review';

export interface SourceInput {
  uri?: string;
  label?: string;
  type?: string;
  observedAt?: string;
  metadata?: JsonObject;
}

export interface MemoryInput {
  spaceId?: string;
  title?: string;
  kind?: string;
  content: JsonValue;
  tags?: string[];
  metadata?: JsonObject;
  sources?: SourceInput[];
  salience?: number;
  confidence?: number;
  observedAt?: string;
  validFrom?: string;
  validTo?: string;
  expiresAt?: string;
  reviewAfter?: string;
  idempotencyKey?: string;
}

export interface MemoryReviseInput extends MemoryInput {
  mode?: 'preserve' | 'replace';
}

export interface MemoryCreateInput extends MemoryInput {
  logicalKey?: string;
}

export interface MemoryRevision {
  id: string;
  memoryId: string;
  revisionNumber: number;
  parentRevisionId: string | null;
  title: string | null;
  kind: string | null;
  content: JsonValue;
  tags: string[];
  metadata: JsonObject;
  sources: SourceInput[];
  salience: number | null;
  confidence: number | null;
  observedAt: string | null;
  validFrom: string | null;
  validTo: string | null;
  expiresAt: string | null;
  reviewAfter: string | null;
  recordedAt: string;
  actor: string | null;
  contentHash: string;
  searchableText: string;
}

export interface MemoryRecord {
  id: string;
  spaceId: string;
  logicalKey: string | null;
  canonicalMemoryId: string | null;
  mergedMemoryCount: number;
  state: MemoryState;
  createdAt: string;
  updatedAt: string;
  currentRevisionId: string;
  indexStatus: IndexStatus;
  revision: MemoryRevision;
  feedbackSummary: FeedbackSummary;
}

export interface MemorySummaryRevision {
  id: string;
  revisionNumber: number;
  title: string | null;
  kind: string | null;
  tags: string[];
  salience: number | null;
  confidence: number | null;
  validFrom: string | null;
  validTo: string | null;
  expiresAt: string | null;
  reviewAfter: string | null;
}

export interface MemorySummaryRecord {
  id: string;
  spaceId: string;
  logicalKey: string | null;
  canonicalMemoryId: string | null;
  mergedMemoryCount: number;
  state: MemoryState;
  updatedAt: string;
  currentRevisionId: string;
  indexStatus: IndexStatus;
  revision: MemorySummaryRevision;
  feedbackSummary: FeedbackSummary;
}

export interface MemorySearchRevision extends MemorySummaryRevision {
  sources: SourceInput[];
  observedAt: string | null;
  recordedAt: string;
  searchableText: string;
}

export interface MemorySearchRecord extends Omit<MemorySummaryRecord, 'revision'> {
  revision: MemorySearchRevision;
}

export interface MemoryHistoryRevision {
  id: string;
  revisionNumber: number;
  parentRevisionId: string | null;
  title: string | null;
  kind: string | null;
  tags: string[];
  sources: SourceInput[];
  salience: number | null;
  confidence: number | null;
  observedAt: string | null;
  validFrom: string | null;
  validTo: string | null;
  expiresAt: string | null;
  reviewAfter: string | null;
  recordedAt: string;
  actor: string | null;
  content?: JsonValue;
  metadata?: JsonObject;
}

export interface MemoryHistoryPage {
  revisions: MemoryHistoryRevision[];
  hasMore: boolean;
}

export interface LogicalMemoryResolution {
  logicalKey: string;
  matchedMemoryId: string;
  redirected: boolean;
  memory: MemoryRecord;
}

export interface MemoryMergeInput {
  canonicalMemoryId: string;
  expectedCanonicalRevisionId: string;
  duplicates: Array<{
    memoryId: string;
    expectedRevisionId: string;
  }>;
  actorId?: string;
  reason?: string;
  metadata?: JsonObject;
  idempotencyKey?: string;
}

export interface MemoryMergeResult {
  operationId: string;
  canonicalMemory: MemoryRecord;
  mergedMemoryIds: string[];
  redirectedMemoryIds: string[];
  actorId: string | null;
  reason: string | null;
  createdAt: string;
}

export interface FeedbackSummary {
  revisionId: string;
  feedbackStatus: FeedbackStatus;
  latestSignal: ContentFeedbackSignal | null;
  latestActorType: FeedbackActorType | null;
  latestAt: string | null;
  reiterationCount: number;
  contentEventCount: number;
  retrievalEventCount: number;
}

export interface MemoryFeedbackInput {
  memoryId: string;
  revisionId?: string;
  scope: FeedbackScope;
  signal: FeedbackSignal;
  actorType: FeedbackActorType;
  actorId?: string;
  query?: string;
  note?: string;
  metadata?: JsonObject;
  idempotencyKey?: string;
}

export interface MemoryFeedback {
  id: string;
  memoryId: string;
  revisionId: string | null;
  scope: StoredFeedbackScope;
  signal: string;
  actorType: FeedbackActorType | null;
  actorId: string | null;
  query: string | null;
  value: number | null;
  note: string | null;
  metadata: JsonObject;
  createdAt: string;
}

export interface MemoryFeedbackListFilters {
  memoryId: string;
  revisionId?: string;
  scope?: StoredFeedbackScope;
  atTime?: string;
  limit?: number;
  cursor?: string;
}

export interface MemoryFeedbackListPage {
  items: MemoryFeedback[];
  nextCursor: string | null;
}

export interface MemoryListFilters {
  preferenceTopics?: string[];
  spaceId?: string;
  spaceIds?: string[];
  state?: MemoryState;
  kind?: string;
  tags?: string[];
  feedbackStatus?: FeedbackStatus;
  limit?: number;
  cursor?: string;
}

export interface MemoryListPage {
  items: (MemorySummaryRecord & { preference?: JsonObject })[];
  nextCursor: string | null;
}

export interface TimeWindow {
  start: string;
  end: string;
}

export interface SearchTemporalContext {
  windows: TimeWindow[];
  source: 'query' | 'explicit';
  atTime?: string;
}

export interface SearchOptions {
  query: string;
  spaceIds?: string[];
  states?: MemoryState[];
  kinds?: string[];
  tags?: string[];
  minConfidence?: number;
  minSalience?: number;
  topK?: number;
  mode?: 'auto' | 'fast' | 'quality' | 'lexical' | 'semantic' | 'phrase';
  atTime?: string;
  validAt?: string;
  timeWindows?: TimeWindow[];
  expandRelations?: boolean;
  includeSourceMetadata?: boolean;
  includeMatch?: boolean;
  preferRuleExcerpt?: boolean;
  relationSpaceIds?: string[];
}

export interface SearchScoreExplanation {
  temporalRank?: number;
  timeMatch?: TimeWindow & { basis: 'content' | 'observed' };
  lexicalRank?: number;
  semanticRank?: number;
  relationBoost?: number;
  exactBoost?: number;
  rerankerScore?: number;
  fusedScore: number;
}

export interface SearchResult {
  memory: MemorySearchRecord;
  excerpt: string;
  segmentPath: string;
  passageRef?: string;
  score: SearchScoreExplanation;
}

export interface SearchStageTimings {
  embedMs?: number;
  exactMs?: number;
  lexicalMs?: number;
  semanticMs?: number;
  rerankMs?: number;
}

export interface SearchResponse {
  /** Internal retrieval order before result pruning. Not part of the MCP payload. */
  rankedPreferenceIds?: string[];
  matchedPreferenceLabels?: Map<string, number>;
  temporal?: SearchTemporalContext;
  query: string;
  mode: string;
  degraded: boolean;
  degradationReason?: string;
  results: SearchResult[];
  timingMs: number;
  stageTimings?: SearchStageTimings;
}

export interface MemoryLink {
  id: string;
  spaceId: string;
  fromMemoryId: string;
  toMemoryId: string;
  relation: string;
  metadata: JsonObject;
  validFrom: string | null;
  validTo: string | null;
  createdAt: string;
  deletedAt: string | null;
}

export type MemoryLinkDirection = 'outgoing' | 'incoming' | 'both';

export interface MemoryTraversalOptions {
  memoryId: string;
  maxDepth?: number;
  atTime?: string;
  relations?: string[];
  direction?: MemoryLinkDirection;
  query?: string;
  limit?: number;
  cursor?: string;
  readableSpaceIds?: string[];
}

export interface MemoryTraversalPathStep {
  link: MemoryLink;
  direction: Exclude<MemoryLinkDirection, 'both'>;
}

export interface MemoryTraversalEntry {
  memory: MemorySearchRecord;
  depth: number;
  via: MemoryLink | null;
  path: MemoryTraversalPathStep[];
  relevanceScore?: number;
  rerankerScore?: number;
}

export interface MemoryTraversalPage {
  items: MemoryTraversalEntry[];
  nextCursor: string | null;
  truncated: boolean;
  atTime: string;
  query?: string;
  degraded: boolean;
  degradationReason?: string;
}

export interface SegmentRecord {
  id: string;
  memoryId: string;
  revisionId: string;
  spaceId: string;
  ordinal: number;
  path: string;
  text: string;
  tokenCount: number;
  contentHash: string;
}

import * as z from 'zod/v4';
import type {
  JsonObject,
  JsonValue,
  MemoryFeedback,
  MemoryHistoryRevision,
  MemoryMergeResult,
  MemoryRecord,
  MemoryRevision,
  MemorySearchRecord,
  MemorySummaryRecord,
  SearchResponse,
  SourceInput,
} from '../domain/types.js';

function isReviewDue(reviewAfter: string | null): boolean {
  return reviewAfter !== null && reviewAfter <= new Date().toISOString();
}

function asJson(value: unknown): JsonValue {
  return z.json().parse(JSON.parse(JSON.stringify(value)));
}

type ToolContent =
  | { type: 'text'; text: string }
  | { type: 'resource_link'; uri: string; name: string; mimeType: string };

export function result(value: unknown, resourceUris: string[] = []) {
  const normalized = asJson(value);
  const content: ToolContent[] = [{ type: 'text', text: JSON.stringify(normalized) }];
  for (const uri of resourceUris) {
    content.push({
      type: 'resource_link',
      uri,
      name: uri.split('/').at(-1) ?? 'memory',
      mimeType: 'application/json',
    });
  }
  return { content, structuredContent: normalized };
}

export function errorResult(value: unknown) {
  return { ...result(value), isError: true };
}

export function memoryResourceUri(memory: Pick<MemoryRecord, 'id' | 'spaceId'>): string {
  return `memory://spaces/${encodeURIComponent(memory.spaceId)}/memories/${memory.id}`;
}

function sourcePayload(source: SourceInput, includeMetadata: boolean): JsonObject {
  const payload: JsonObject = {};
  if (source.uri !== undefined) payload.uri = source.uri;
  if (source.label !== undefined) payload.label = source.label;
  if (source.type !== undefined) payload.type = source.type;
  if (source.observedAt !== undefined) payload.observedAt = source.observedAt;
  if (includeMetadata && source.metadata && Object.keys(source.metadata).length > 0) {
    payload.metadata = source.metadata;
  }
  return payload;
}

function compactSourcePayload(
  source: SourceInput,
  includeMetadata: boolean,
  inheritedObservedAt: string | null,
): JsonObject {
  const payload = sourcePayload(source, includeMetadata);
  if (source.observedAt === inheritedObservedAt) delete payload.observedAt;
  return payload;
}

export function revisionPayload(
  revision: MemoryRevision | MemoryHistoryRevision,
  includeContent: boolean,
  compact = false,
): JsonObject {
  const payload: JsonObject = {
    id: revision.id,
    revisionNumber: revision.revisionNumber,
    recordedAt: revision.recordedAt,
  };
  if (revision.parentRevisionId !== null) payload.parentRevisionId = revision.parentRevisionId;
  if (revision.title !== null) payload.title = revision.title;
  if (revision.kind !== null) payload.kind = revision.kind;
  if (revision.tags.length > 0) payload.tags = revision.tags;
  if (revision.salience !== null) payload.salience = revision.salience;
  if (revision.confidence !== null) payload.confidence = revision.confidence;
  if (revision.observedAt !== null) payload.observedAt = revision.observedAt;
  if (revision.validFrom !== null) payload.validFrom = revision.validFrom;
  if (revision.validTo !== null) payload.validTo = revision.validTo;
  if (revision.expiresAt !== null) payload.expiresAt = revision.expiresAt;
  if (revision.reviewAfter !== null) payload.reviewAfter = revision.reviewAfter;
  if (isReviewDue(revision.reviewAfter)) payload.reviewDue = true;
  if (revision.actor !== null) payload.actor = revision.actor;
  if (revision.sources.length > 0) {
    payload.sources = revision.sources.map((source) =>
      compact
        ? compactSourcePayload(source, includeContent, revision.observedAt)
        : sourcePayload(source, includeContent),
    );
  }
  if (includeContent) {
    if (revision.content !== undefined) payload.content = revision.content;
    if (revision.metadata && Object.keys(revision.metadata).length > 0) {
      payload.metadata = revision.metadata;
    }
  }
  return payload;
}

function addReiterationCount(
  payload: JsonObject,
  memory: Pick<MemorySummaryRecord, 'revision' | 'feedbackSummary'>,
): void {
  if (memory.revision.kind === 'user-preference' && memory.feedbackSummary.reiterationCount > 0) {
    payload.reiterationCount = memory.feedbackSummary.reiterationCount;
  }
}

function feedbackSummaryPayload(memory: MemoryRecord, compact = false): JsonObject {
  const summary = memory.feedbackSummary;
  const payload: JsonObject = { feedbackStatus: summary.feedbackStatus };
  addReiterationCount(payload, memory);
  if (!compact) payload.revisionId = summary.revisionId;
  if (!compact || summary.contentEventCount > 0) {
    payload.contentEventCount = summary.contentEventCount;
  }
  if (!compact || summary.retrievalEventCount > 0) {
    payload.retrievalEventCount = summary.retrievalEventCount;
  }
  if (summary.latestSignal !== null) payload.latestSignal = summary.latestSignal;
  if (summary.latestActorType !== null) payload.latestActorType = summary.latestActorType;
  if (summary.latestAt !== null) payload.latestAt = summary.latestAt;
  return payload;
}

function addCompactFeedbackStatus(
  payload: JsonObject,
  memory: Pick<MemorySummaryRecord, 'revision' | 'feedbackSummary'>,
): void {
  addReiterationCount(payload, memory);
  if (memory.feedbackSummary.feedbackStatus !== 'unreviewed') {
    payload.feedbackStatus = memory.feedbackSummary.feedbackStatus;
  }
}

export function memoryDetail(memory: MemoryRecord, compact = false): JsonObject {
  const payload: JsonObject = {
    id: memory.id,
    spaceId: memory.spaceId,
    state: memory.state,
    createdAt: memory.createdAt,
    updatedAt: memory.updatedAt,
    revision: revisionPayload(memory.revision, true, compact),
    feedbackSummary: feedbackSummaryPayload(memory, compact),
  };
  if (!compact || memory.currentRevisionId !== memory.revision.id) {
    payload.currentRevisionId = memory.currentRevisionId;
  }
  if (!compact || memory.indexStatus !== 'ready') payload.indexStatus = memory.indexStatus;
  if (memory.logicalKey !== null) payload.logicalKey = memory.logicalKey;
  if (memory.canonicalMemoryId !== null) payload.canonicalMemoryId = memory.canonicalMemoryId;
  if (memory.mergedMemoryCount > 0) payload.mergedMemoryCount = memory.mergedMemoryCount;
  return payload;
}

export function memorySummary(
  memory: MemoryRecord | MemorySearchRecord | MemorySummaryRecord,
  options: { includeState: boolean },
): JsonObject {
  const revision = memory.revision;
  const payload: JsonObject = {
    id: memory.id,
    spaceId: memory.spaceId,
    revisionId: revision.id,
    updatedAt: memory.updatedAt,
  };
  if (options.includeState) payload.state = memory.state;
  if (memory.indexStatus !== 'ready') payload.indexStatus = memory.indexStatus;
  if (revision.title !== null) payload.title = revision.title;
  if (memory.logicalKey !== null) payload.logicalKey = memory.logicalKey;
  if (memory.canonicalMemoryId !== null) payload.canonicalMemoryId = memory.canonicalMemoryId;
  if (memory.mergedMemoryCount > 0) payload.mergedMemoryCount = memory.mergedMemoryCount;
  if (revision.kind !== null) payload.kind = revision.kind;
  if (revision.tags.length > 0) payload.tags = revision.tags;
  if (revision.salience !== null) payload.salience = revision.salience;
  if (revision.confidence !== null) payload.confidence = revision.confidence;
  if (revision.validFrom !== null) payload.validFrom = revision.validFrom;
  if (revision.validTo !== null) payload.validTo = revision.validTo;
  if (revision.expiresAt !== null) payload.expiresAt = revision.expiresAt;
  if (revision.reviewAfter !== null) payload.reviewAfter = revision.reviewAfter;
  if (isReviewDue(revision.reviewAfter)) payload.reviewDue = true;
  addCompactFeedbackStatus(payload, memory);
  return payload;
}

export function mutationAcknowledgement(memory: MemoryRecord): JsonObject {
  const payload: JsonObject = {
    id: memory.id,
    spaceId: memory.spaceId,
    state: memory.state,
    revisionId: memory.revision.id,
    indexStatus: memory.indexStatus,
    recordedAt: memory.revision.recordedAt,
  };
  if (memory.logicalKey !== null) payload.logicalKey = memory.logicalKey;
  return payload;
}

export function lifecycleAcknowledgement(memory: MemoryRecord): JsonObject {
  return {
    id: memory.id,
    state: memory.state,
    updatedAt: memory.updatedAt,
  };
}

export function deletionAcknowledgement(memoryId: string): JsonObject {
  return { id: memoryId, deleted: true };
}

export function mergeAcknowledgement(merge: MemoryMergeResult): JsonObject {
  const payload: JsonObject = {
    operationId: merge.operationId,
    canonicalMemoryId: merge.canonicalMemory.id,
    canonicalRevisionId: merge.canonicalMemory.currentRevisionId,
    mergedMemoryIds: merge.mergedMemoryIds,
    createdAt: merge.createdAt,
  };
  if (merge.redirectedMemoryIds.length !== merge.mergedMemoryIds.length) {
    payload.redirectedMemoryCount = merge.redirectedMemoryIds.length;
  }
  return payload;
}

export function feedbackPayload(
  feedback: MemoryFeedback,
  options: { includeDetails: boolean; includeMemoryId: boolean },
): JsonObject {
  const payload: JsonObject = {
    id: feedback.id,
    scope: feedback.scope,
    signal: feedback.signal,
    createdAt: feedback.createdAt,
  };
  if (options.includeMemoryId) payload.memoryId = feedback.memoryId;
  if (feedback.revisionId !== null) payload.revisionId = feedback.revisionId;
  if (feedback.actorType !== null) payload.actorType = feedback.actorType;
  if (feedback.actorId !== null) payload.actorId = feedback.actorId;
  if (options.includeDetails) {
    if (feedback.query !== null) payload.query = feedback.query;
    if (feedback.value !== null) payload.value = feedback.value;
    if (feedback.note !== null) payload.note = feedback.note;
    if (Object.keys(feedback.metadata).length > 0) payload.metadata = feedback.metadata;
  }
  return payload;
}

export function feedbackAcknowledgement(feedback: MemoryFeedback): JsonObject {
  const payload: JsonObject = {
    id: feedback.id,
    memoryId: feedback.memoryId,
    createdAt: feedback.createdAt,
  };
  if (feedback.revisionId !== null) payload.revisionId = feedback.revisionId;
  return payload;
}

export function spacePayload(
  space: unknown,
  options: { acknowledgement?: boolean; includeMetadata?: boolean } = {},
): JsonObject {
  const parsed = z
    .object({
      id: z.string(),
      name: z.string(),
      description: z.string().nullable(),
      metadata: z.record(z.string(), z.json()),
      createdAt: z.string(),
      deletedAt: z.string().nullable(),
    })
    .parse(space);
  if (options.acknowledgement) return { id: parsed.id, createdAt: parsed.createdAt };
  const payload: JsonObject = { id: parsed.id, name: parsed.name };
  if (parsed.description !== null) payload.description = parsed.description;
  if (options.includeMetadata && Object.keys(parsed.metadata).length > 0) {
    payload.metadata = parsed.metadata;
  }
  if (parsed.deletedAt !== null) payload.deletedAt = parsed.deletedAt;
  return payload;
}

export function linkAcknowledgement(link: { id: string; createdAt: string }): JsonObject {
  return { id: link.id, createdAt: link.createdAt };
}

export function unlinkAcknowledgement(link: { id: string; deletedAt: string | null }): JsonObject {
  const payload: JsonObject = { id: link.id, deleted: true };
  if (link.deletedAt !== null) payload.deletedAt = link.deletedAt;
  return payload;
}

function compactExcerpt(excerpt: string, memory: MemorySearchRecord): string {
  const lines = excerpt.split('\n');
  const headers = [
    memory.revision.title !== null ? `Title: ${memory.revision.title}` : null,
    memory.revision.kind !== null ? `Kind: ${memory.revision.kind}` : null,
    memory.revision.tags.length > 0 ? `Tags: ${memory.revision.tags.join(', ')}` : null,
  ].filter((header): header is string => header !== null);
  for (const header of headers) {
    if (lines[0] === header) lines.shift();
  }
  return lines.join('\n');
}

export function compactSearch(
  response: SearchResponse,
  options: { explain: boolean; includeEvidence: boolean; includeSourceMetadata: boolean },
): JsonObject {
  const payload: JsonObject = {
    results: response.results.map(({ memory, excerpt, segmentPath, passageRef, score }) => {
      const item: JsonObject = {
        id: memory.id,
        revisionId: memory.revision.id,
        spaceId: memory.spaceId,
        state: memory.state,
        excerpt: compactExcerpt(excerpt, memory),
        recordedAt: memory.revision.recordedAt,
      };
      if (memory.revision.id !== memory.currentRevisionId) {
        item.currentRevisionId = memory.currentRevisionId;
      }
      if (memory.logicalKey !== null) item.logicalKey = memory.logicalKey;
      if (memory.canonicalMemoryId !== null) item.canonicalMemoryId = memory.canonicalMemoryId;
      if (memory.mergedMemoryCount > 0) item.mergedMemoryCount = memory.mergedMemoryCount;
      if (memory.revision.title !== null) item.title = memory.revision.title;
      if (memory.revision.kind !== null) item.kind = memory.revision.kind;
      if (memory.revision.tags.length > 0) item.tags = memory.revision.tags;
      if (score.timeMatch) item.timeMatch = asJson(score.timeMatch);
      if (options.explain || options.includeEvidence) item.segmentPath = segmentPath;
      if (passageRef !== undefined) item.passageRef = passageRef;
      if (options.explain) item.score = asJson(score);
      if (memory.revision.salience !== null) item.salience = memory.revision.salience;
      if (memory.revision.confidence !== null) item.confidence = memory.revision.confidence;
      if (memory.revision.observedAt !== null) item.observedAt = memory.revision.observedAt;
      if (memory.revision.validFrom !== null) item.validFrom = memory.revision.validFrom;
      if (memory.revision.validTo !== null) item.validTo = memory.revision.validTo;
      if (memory.revision.reviewAfter !== null) item.reviewAfter = memory.revision.reviewAfter;
      if (isReviewDue(memory.revision.reviewAfter)) item.reviewDue = true;
      addCompactFeedbackStatus(item, memory);
      if (memory.revision.sources.length > 0) {
        item.sources = memory.revision.sources.map((source) =>
          compactSourcePayload(source, options.includeSourceMetadata, memory.revision.observedAt),
        );
      }
      return item;
    }),
  };
  if (response.degraded) payload.degraded = true;
  if (response.temporal) payload.temporal = asJson(response.temporal);
  if (response.degradationReason) payload.degradationReason = response.degradationReason;
  if (options.explain) {
    payload.mode = response.mode;
    payload.timingMs = response.timingMs;
    if (response.stageTimings) payload.stageTimings = asJson(response.stageTimings);
  }
  return payload;
}

import type { McpServer } from '@modelcontextprotocol/server';
import * as z from 'zod/v4';
import type { JsonObject, MemoryHistoryPage } from '../../domain/types.js';
import { compileSchema } from '../../validation.js';
import type { ToolContext } from '../access.js';
import { evidenceWindow, matchedEvidenceWindow } from '../evidence-window.js';
import { toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import {
  memoryDetail,
  memoryResourceUri,
  memorySummary,
  result,
  revisionPayload,
} from '../presenters.js';

const historyCursorSchema = compileSchema(
  z.object({ beforeRevisionNumber: z.number().int().positive() }),
);

function decodeHistoryCursor(cursor: string): number {
  try {
    const decoded = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8'));
    return historyCursorSchema.parse(decoded).beforeRevisionNumber;
  } catch {
    throw new Error('Invalid memory history cursor');
  }
}

function encodeHistoryCursor(beforeRevisionNumber: number): string {
  return Buffer.from(JSON.stringify({ beforeRevisionNumber }), 'utf8').toString('base64url');
}

function historyPage(page: MemoryHistoryPage, includeContent: boolean): JsonObject {
  const last = page.revisions.at(-1);
  const payload: JsonObject = {
    revisions: page.revisions.map((revision) => revisionPayload(revision, includeContent, true)),
  };
  if (page.hasMore && last !== undefined) {
    payload.nextCursor = encodeHistoryCursor(last.revisionNumber);
  }
  return payload;
}

export function registerReadTools(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'memory_get',
    {
      title: 'Get memory',
      description:
        'Read a full memory with sources and a feedback summary. Use atTime for the recorded revision or memory_search validAt for real-world validity.',
      inputSchema: toolInputSchemas.memory_get,
      outputSchema: toolOutputSchemas.memory_get,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async ({ memoryId, revisionId, atTime }) => {
      access.requireMemory(memoryId, 'read');
      const options = { ...(revisionId ? { revisionId } : {}), ...(atTime ? { atTime } : {}) };
      const memory = service.getMemory(memoryId, options);
      return result(memoryDetail(memory, true), [memoryResourceUri(memory)]);
    },
  );

  server.registerTool(
    'memory_read_evidence',
    {
      title: 'Read an evidence window',
      description:
        'Read a bounded evidence window at the requested revision. Pass passageRef to open the indexed match, or pass a field path and optional literal anchor. Pass end as offset to read more.',
      inputSchema: toolInputSchemas.memory_read_evidence,
      outputSchema: toolOutputSchemas.memory_read_evidence,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async ({ memoryId, revisionId, path, passageRef, anchor, offset, maxChars }) => {
      access.requireMemory(memoryId, 'read');
      const memory = service.getMemory(memoryId, revisionId ? { revisionId } : {});
      if (passageRef !== undefined) {
        const segment = service.readIndexedPassage(memoryId, memory.revision.id, passageRef);
        return result({
          memoryId,
          revisionId: memory.revision.id,
          path: segment.path,
          ...matchedEvidenceWindow(memory.revision, segment, offset, maxChars),
        });
      }
      if (path === undefined) throw new Error('A field path is required');
      return result({
        memoryId,
        revisionId: memory.revision.id,
        path,
        ...evidenceWindow(memory.revision, { path, anchor, offset, maxChars }),
      });
    },
  );

  server.registerTool(
    'memory_get_by_key',
    {
      title: 'Get memory by logical key',
      description:
        'Resolve an exact logicalKey in a space, following redirects to the canonical memory. Defaults to space "default".',
      inputSchema: toolInputSchemas.memory_get_by_key,
      outputSchema: toolOutputSchemas.memory_get_by_key,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async ({ spaceId, logicalKey, atTime }) => {
      const selectedSpaceId = spaceId ?? 'default';
      access.requireActiveSpace(selectedSpaceId, 'read');
      const resolution = service.getMemoryByLogicalKey(selectedSpaceId, logicalKey, atTime);
      return result(
        {
          ...(resolution.redirected ? { redirectedFromMemoryId: resolution.matchedMemoryId } : {}),
          memory: memoryDetail(resolution.memory, true),
        },
        [memoryResourceUri(resolution.memory)],
      );
    },
  );

  server.registerTool(
    'memory_history',
    {
      title: 'Get memory history',
      description:
        'Read revision history, newest first. Use includeContent for full revisions and nextCursor for more pages.',
      inputSchema: toolInputSchemas.memory_history,
      outputSchema: toolOutputSchemas.memory_history,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async ({ memoryId, includeContent, limit, cursor }) => {
      access.requireMemory(memoryId, 'read');
      const beforeRevisionNumber = cursor ? decodeHistoryCursor(cursor) : undefined;
      const page = service.getHistoryPage(memoryId, {
        includeContent: includeContent ?? false,
        limit: limit ?? 20,
        ...(beforeRevisionNumber ? { beforeRevisionNumber } : {}),
      });
      return result(historyPage(page, includeContent ?? false));
    },
  );

  server.registerTool(
    'memory_list',
    {
      title: 'List memories',
      description:
        'Browse compact summaries. For applicable rules pass spaceId and exact preferenceTopics from search together. Read item.preference with scope and exceptions. Defaults to active memories.',
      inputSchema: toolInputSchemas.memory_list,
      outputSchema: toolOutputSchemas.memory_list,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      if (args.spaceId) access.requireActiveSpace(args.spaceId, 'read');
      const authorizedSpaceIds = args.spaceId ? undefined : access.readableSpaceIds();
      if (
        args.preferenceTopics &&
        (!args.spaceId ||
          (args.kind && args.kind !== 'user-preference') ||
          args.state === 'archived')
      ) {
        throw new Error('preferenceTopics requires one spaceId and active user preferences.');
      }
      const filters = {
        ...(args.spaceId ? { spaceId: args.spaceId } : {}),
        ...(authorizedSpaceIds !== undefined ? { spaceIds: authorizedSpaceIds } : {}),
        ...(args.state ? { state: args.state } : {}),
        ...(args.kind ? { kind: args.kind } : {}),
        ...(args.preferenceTopics ? { preferenceTopics: args.preferenceTopics } : {}),
        ...(args.tags ? { tags: args.tags } : {}),
        ...(args.feedbackStatus ? { feedbackStatus: args.feedbackStatus } : {}),
        ...(args.limit ? { limit: args.limit } : {}),
        ...(args.cursor ? { cursor: args.cursor } : {}),
      };
      const page = service.listMemories(filters);
      return result({
        items: page.items.map((memory) => {
          const item = memorySummary(memory, { includeState: false });
          if (memory.preference) item.preference = memory.preference;
          return item;
        }),
        ...(page.nextCursor ? { nextCursor: page.nextCursor } : {}),
      });
    },
  );
}

import type { McpServer } from '@modelcontextprotocol/server';
import type { ToolContext } from '../access.js';
import { toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import { feedbackAcknowledgement, feedbackPayload, result } from '../presenters.js';

export function registerFeedbackTools(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'memory_feedback',
    {
      title: 'Record memory feedback',
      description:
        'Record feedback. When the user repeats an unchanged preference after a miss, find the canonical rule and record once on its current revisionId with scope "content", signal "correct", actorType "user", metadata {"reiterated":true}. Use a distinct idempotencyKey per reminder and reuse it for retries. Skip ordinary mentions and one-off exceptions. Revise changed rules instead. Omit query for content. Retrieval requires revisionId and query.',
      inputSchema: toolInputSchemas.memory_feedback,
      outputSchema: toolOutputSchemas.memory_feedback,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false },
    },
    async (args) => {
      access.requireMemory(args.memoryId, 'write');
      const actorId = access.actor(args.actorId);
      return result(
        feedbackAcknowledgement(
          service.recordFeedback({
            memoryId: args.memoryId,
            ...(args.revisionId ? { revisionId: args.revisionId } : {}),
            scope: args.scope,
            signal: args.signal,
            actorType: args.actorType,
            ...(actorId ? { actorId } : {}),
            ...(args.query ? { query: args.query } : {}),
            ...(args.note ? { note: args.note } : {}),
            ...(args.metadata ? { metadata: args.metadata } : {}),
            ...(args.idempotencyKey ? { idempotencyKey: args.idempotencyKey } : {}),
          }),
        ),
      );
    },
  );

  server.registerTool(
    'memory_feedback_list',
    {
      title: 'List memory feedback',
      description:
        'Read feedback history for a memory or revision. Use includeDetails for notes, queries, and metadata.',
      inputSchema: toolInputSchemas.memory_feedback_list,
      outputSchema: toolOutputSchemas.memory_feedback_list,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      access.requireMemory(args.memoryId, 'read');
      const page = service.listFeedback({
        memoryId: args.memoryId,
        ...(args.revisionId ? { revisionId: args.revisionId } : {}),
        ...(args.scope ? { scope: args.scope } : {}),
        ...(args.atTime ? { atTime: args.atTime } : {}),
        ...(args.limit ? { limit: args.limit } : {}),
        ...(args.cursor ? { cursor: args.cursor } : {}),
      });
      return result({
        items: page.items.map((feedback) =>
          feedbackPayload(feedback, {
            includeDetails: args.includeDetails ?? false,
            includeMemoryId: false,
          }),
        ),
        ...(page.nextCursor ? { nextCursor: page.nextCursor } : {}),
      });
    },
  );
}

import type { McpServer } from '@modelcontextprotocol/server';
import type { ToolContext } from '../access.js';
import { toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import {
  linkAcknowledgement,
  memorySummary,
  result,
  unlinkAcknowledgement,
} from '../presenters.js';

export function registerRelationshipTools(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'memory_link',
    {
      title: 'Link memories',
      description:
        'Create an idempotent typed relationship between memories. Cross-space links require write access to both spaces.',
      inputSchema: toolInputSchemas.memory_link,
      outputSchema: toolOutputSchemas.memory_link,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      access.requireMemory(args.fromMemoryId, 'write');
      access.requireMemory(args.toMemoryId, 'write');
      return result(
        linkAcknowledgement(
          service.createLink({
            fromMemoryId: args.fromMemoryId,
            toMemoryId: args.toMemoryId,
            relation: args.relation,
            ...(args.metadata ? { metadata: args.metadata } : {}),
            ...(args.validFrom ? { validFrom: args.validFrom } : {}),
            ...(args.validTo ? { validTo: args.validTo } : {}),
          }),
        ),
      );
    },
  );

  server.registerTool(
    'memory_unlink',
    {
      title: 'Remove memory link',
      description:
        'Remove a relationship and preserve its audit history. Cross-space links require write access to both spaces.',
      inputSchema: toolInputSchemas.memory_unlink,
      outputSchema: toolOutputSchemas.memory_unlink,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true },
    },
    async ({ linkId }) => {
      access.requireLink(linkId, 'write');
      return result(unlinkAcknowledgement(service.unlink(linkId)));
    },
  );

  server.registerTool(
    'memory_traverse',
    {
      title: 'Traverse memory relationships',
      description:
        'Explore relationship paths from a memory. Optionally rank by query. Keep query, filters, direction, and depth unchanged when using nextCursor.',
      inputSchema: toolInputSchemas.memory_traverse,
      outputSchema: toolOutputSchemas.memory_traverse,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      access.requireMemory(args.memoryId, 'read');
      const readableSpaceIds = access.readableSpaceIds();
      const page = await service.traverse({
        memoryId: args.memoryId,
        ...(args.maxDepth !== undefined ? { maxDepth: args.maxDepth } : {}),
        ...(args.atTime ? { atTime: args.atTime } : {}),
        ...(args.relations ? { relations: args.relations } : {}),
        ...(args.direction ? { direction: args.direction } : {}),
        ...(args.query ? { query: args.query } : {}),
        ...(args.limit !== undefined ? { limit: args.limit } : {}),
        ...(args.cursor ? { cursor: args.cursor } : {}),
        ...(readableSpaceIds !== undefined ? { readableSpaceIds } : {}),
      });
      return result({
        items: page.items.map((entry) => ({
          memory: memorySummary(entry.memory, { includeState: true }),
          depth: entry.depth,
          path: entry.path.map((step) => ({
            linkId: step.link.id,
            relation: step.link.relation,
            direction: step.direction,
            fromMemoryId: step.link.fromMemoryId,
            toMemoryId: step.link.toMemoryId,
            ...(step.link.validFrom ? { validFrom: step.link.validFrom } : {}),
            ...(step.link.validTo ? { validTo: step.link.validTo } : {}),
            ...(Object.keys(step.link.metadata).length > 0 ? { metadata: step.link.metadata } : {}),
          })),
          ...(args.explain && entry.relevanceScore !== undefined
            ? { relevanceScore: entry.relevanceScore }
            : {}),
          ...(args.explain && entry.rerankerScore !== undefined
            ? { rerankerScore: entry.rerankerScore }
            : {}),
        })),
        ...(page.nextCursor ? { nextCursor: page.nextCursor } : {}),
        ...(page.truncated ? { truncated: true } : {}),
        atTime: page.atTime,
        ...(page.degraded ? { degraded: true } : {}),
        ...(page.degradationReason ? { degradationReason: page.degradationReason } : {}),
      });
    },
  );
}

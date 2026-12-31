import type { McpServer } from '@modelcontextprotocol/server';
import { MemoryAccessError } from '../../access/authorization.js';
import type { ToolContext } from '../access.js';
import { toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import { result, spacePayload } from '../presenters.js';

export function registerSpaceTools(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'space_create',
    {
      title: 'Create memory space',
      description: 'Create a named memory space. Protected mode requires a pre-authorized id.',
      inputSchema: toolInputSchemas.space_create,
      outputSchema: toolOutputSchemas.space_create,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false },
    },
    async (args) => {
      if (access.protected && !args.id) {
        throw new MemoryAccessError(
          'access-denied',
          'protected space creation requires an explicit pre-authorized id',
        );
      }
      if (args.id) access.requireSpace(args.id, 'manage');
      const input = {
        name: args.name,
        ...(args.id ? { id: args.id } : {}),
        ...(args.description ? { description: args.description } : {}),
        ...(args.metadata ? { metadata: args.metadata } : {}),
      };
      return result(spacePayload(service.createSpace(input), { acknowledgement: true }));
    },
  );

  server.registerTool(
    'space_list',
    {
      title: 'List memory spaces',
      description:
        'Find accessible spaces by ID or query and use their IDs to scope memory searches. Defaults to active spaces.',
      inputSchema: toolInputSchemas.space_list,
      outputSchema: toolOutputSchemas.space_list,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      if (args.id) access.requireSpace(args.id, 'read', true);
      const readableSpaceIds = access.readableSpaceIds();
      const page = service.listSpaces({
        ...(readableSpaceIds !== undefined ? { spaceIds: readableSpaceIds } : {}),
        ...(args.id ? { id: args.id } : {}),
        ...(args.query ? { query: args.query } : {}),
        ...(args.state ? { state: args.state } : {}),
        ...(args.includeMetadata !== undefined ? { includeMetadata: args.includeMetadata } : {}),
        ...(args.limit ? { limit: args.limit } : {}),
        ...(args.cursor ? { cursor: args.cursor } : {}),
      });
      return result({
        items: page.items.map((space) =>
          spacePayload(space, { includeMetadata: args.includeMetadata ?? false }),
        ),
        ...(page.nextCursor ? { nextCursor: page.nextCursor } : {}),
      });
    },
  );

  server.registerTool(
    'space_delete',
    {
      title: 'Soft-delete memory space',
      description: 'Soft-delete a non-default space and hide its memories until restored.',
      inputSchema: toolInputSchemas.space_delete,
      outputSchema: toolOutputSchemas.space_delete,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true },
    },
    async ({ spaceId }) => {
      access.requireSpace(spaceId, 'manage', true);
      const space = service.deleteSpace(spaceId);
      return result({ id: space.id, deleted: true, deletedAt: space.deletedAt });
    },
  );

  server.registerTool(
    'space_restore',
    {
      title: 'Restore memory space',
      description: 'Restore a soft-deleted space and its preserved data.',
      inputSchema: toolInputSchemas.space_restore,
      outputSchema: toolOutputSchemas.space_restore,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true },
    },
    async ({ spaceId }) => {
      access.requireSpace(spaceId, 'manage', true);
      const space = service.restoreSpace(spaceId);
      return result({ id: space.id, restored: true });
    },
  );
}

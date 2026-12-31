import { type McpServer, ResourceTemplate } from '@modelcontextprotocol/server';
import { MemoryAccessError } from '../access/authorization.js';
import type { ToolContext } from './access.js';
import { memoryDetail, revisionPayload } from './presenters.js';

export function registerResources(server: McpServer, { service, access }: ToolContext) {
  const resourceMemory = (variables: Record<string, string | string[]>) => {
    const memoryId = String(variables.memoryId);
    const requestedSpaceId = decodeURIComponent(String(variables.spaceId));
    const actualSpaceId = access.requireMemory(memoryId, 'read');
    if (actualSpaceId !== null && actualSpaceId !== requestedSpaceId) {
      throw new MemoryAccessError('not-found-or-inaccessible');
    }
    return service.getMemory(memoryId);
  };
  server.registerResource(
    'memory',
    new ResourceTemplate('memory://spaces/{spaceId}/memories/{memoryId}', { list: undefined }),
    {
      title: 'Memory',
      description: 'The complete current representation of a stored memory.',
      mimeType: 'application/json',
      cacheHint: { ttlMs: 0, cacheScope: 'private' },
    },
    async (uri, variables) => {
      const memory = resourceMemory(variables);
      return {
        contents: [
          {
            uri: uri.href,
            mimeType: 'application/json',
            text: JSON.stringify(memoryDetail(memory)),
          },
        ],
      };
    },
  );

  server.registerResource(
    'memory-history',
    new ResourceTemplate('memory://spaces/{spaceId}/memories/{memoryId}/history', {
      list: undefined,
    }),
    {
      title: 'Memory history',
      description: 'All immutable revisions of a memory.',
      mimeType: 'application/json',
      cacheHint: { ttlMs: 0, cacheScope: 'private' },
    },
    async (uri, variables) => {
      const memory = resourceMemory(variables);
      return {
        contents: [
          {
            uri: uri.href,
            mimeType: 'application/json',
            text: JSON.stringify(
              service.getHistory(memory.id).map((revision) => revisionPayload(revision, true)),
            ),
          },
        ],
      };
    },
  );
}

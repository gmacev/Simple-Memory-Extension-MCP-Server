import {
  type AccessContext,
  type AuthorizationService,
  MemoryAccessError,
  type SpaceAccessLevel,
} from '../access/authorization.js';
import type { MemoryService } from '../application/memory-service.js';
import type { toolInputSchemas } from './input-schemas.js';

export const mcpToolAccessLevels = {
  space_create: 'manage',
  space_list: 'read',
  space_delete: 'manage',
  space_restore: 'manage',
  memory_create: 'write',
  memory_revise: 'write',
  memory_merge: 'manage',
  memory_get: 'read',
  memory_read_evidence: 'read',
  memory_get_by_key: 'read',
  memory_history: 'read',
  memory_list: 'read',
  memory_search: 'read',
  memory_archive: 'write',
  memory_restore: 'write',
  memory_delete: 'manage',
  memory_link: 'write',
  memory_unlink: 'write',
  memory_traverse: 'read',
  memory_feedback: 'write',
  memory_feedback_list: 'read',
  memory_status: 'read',
} as const satisfies Record<keyof typeof toolInputSchemas, SpaceAccessLevel>;

// Bind authorization to one MCP session. The underlying service can be shared by other clients.
export function createToolContext(
  service: MemoryService,
  authorization: AuthorizationService,
  context: AccessContext,
) {
  const requireSpace = (spaceId: string, level: SpaceAccessLevel, hideExistence = false) =>
    authorization.requireSpace(context, spaceId, level, hideExistence);
  const requireActiveSpace = (
    spaceId: string,
    level: SpaceAccessLevel,
    hideExistence = false,
  ): void => {
    requireSpace(spaceId, level, hideExistence);
    if (service.spaceState(spaceId) !== 'active') {
      throw new MemoryAccessError('not-found-or-inaccessible');
    }
  };
  const requireMemory = (memoryId: string, level: SpaceAccessLevel): string | null => {
    const spaceId = service.memorySpaceId(memoryId);
    if (spaceId === null) {
      if (authorization.protected) throw new MemoryAccessError('not-found-or-inaccessible');
      return null;
    }
    requireActiveSpace(spaceId, level, true);
    return spaceId;
  };
  const requireLink = (
    linkId: string,
    level: SpaceAccessLevel,
  ): { fromSpaceId: string; toSpaceId: string } | null => {
    const endpointSpaces = service.linkSpaceIds(linkId);
    if (endpointSpaces === null) {
      if (authorization.protected) throw new MemoryAccessError('not-found-or-inaccessible');
      return null;
    }
    const spaceIds = [...new Set([endpointSpaces.fromSpaceId, endpointSpaces.toSpaceId])];
    if (spaceIds.some((spaceId) => !authorization.can(context, spaceId, 'read'))) {
      throw new MemoryAccessError('not-found-or-inaccessible');
    }
    for (const spaceId of spaceIds) requireActiveSpace(spaceId, level, true);
    return endpointSpaces;
  };

  return {
    service,
    access: {
      requireActiveSpace,
      requireMemory,
      requireLink,
      protected: authorization.protected,
      requireSpace,
      readableSpaceIds: () => authorization.spaceIds(context, 'read'),
      canRead: (spaceId: string) => authorization.can(context, spaceId, 'read'),
      actor: (requested?: string) => authorization.actor(context, requested),
      isAdministrator: () => context.mode === 'open' || authorization.hasWildcardManage(context),
    },
  };
}

export type ToolContext = ReturnType<typeof createToolContext>;

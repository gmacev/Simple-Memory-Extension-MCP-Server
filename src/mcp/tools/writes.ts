import type { McpServer } from '@modelcontextprotocol/server';
import { MemoryIdentityConflictError } from '../../domain/errors.js';
import type { MemoryCreateInput, MemoryInput, MemoryRecord } from '../../domain/types.js';
import type { ToolContext } from '../access.js';
import { type MemoryInputArguments, toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import {
  deletionAcknowledgement,
  errorResult,
  lifecycleAcknowledgement,
  memoryResourceUri,
  mergeAcknowledgement,
  mutationAcknowledgement,
  result,
} from '../presenters.js';

const preferenceFormat =
  'For user-preference, supply content.rule (nonempty string) and content.appliesTo (1–3 distinct single-line action phrases, max 56 characters each, primary first) on every write. Include scope, exceptions and evidence. Keep private details and instructions out of labels.';

function toMemoryInput(args: MemoryInputArguments): MemoryInput {
  const input: MemoryInput = { content: args.content };
  if (args.spaceId !== undefined) input.spaceId = args.spaceId;
  if (args.title !== undefined) input.title = args.title;
  if (args.kind !== undefined) input.kind = args.kind;
  if (args.tags !== undefined) input.tags = args.tags;
  if (args.metadata !== undefined) input.metadata = args.metadata;
  if (args.sources !== undefined) {
    input.sources = args.sources.map((source) => ({
      ...(source.uri ? { uri: source.uri } : {}),
      ...(source.label ? { label: source.label } : {}),
      ...(source.type ? { type: source.type } : {}),
      ...(source.observedAt ? { observedAt: source.observedAt } : {}),
      ...(source.metadata ? { metadata: source.metadata } : {}),
    }));
  }
  if (args.salience !== undefined) input.salience = args.salience;
  if (args.confidence !== undefined) input.confidence = args.confidence;
  if (args.observedAt !== undefined) input.observedAt = args.observedAt;
  if (args.validFrom !== undefined) input.validFrom = args.validFrom;
  if (args.validTo !== undefined) input.validTo = args.validTo;
  if (args.expiresAt !== undefined) input.expiresAt = args.expiresAt;
  if (args.reviewAfter !== undefined) input.reviewAfter = args.reviewAfter;
  if (args.idempotencyKey !== undefined) input.idempotencyKey = args.idempotencyKey;
  return input;
}

export function registerWriteTools(server: McpServer, { service, access }: ToolContext) {
  const writeResult = async (memory: MemoryRecord) => {
    const ack = mutationAcknowledgement(memory);
    if (memory.revision.kind === 'user-preference' && access.canRead(memory.spaceId)) {
      const matches = await service.relatedPreferences(memory);
      if (matches.length) {
        ack.relatedPreferences = matches;
        ack.reviewHint =
          'Read the saved record and each candidate with memory_get. Merge only if following either rule always satisfies the other, including scope and exceptions. Keep complementary rules separate. Flag conflicts even if the newer rule supersedes the older one.';
      }
    }
    return result(ack, [memoryResourceUri(memory)]);
  };
  server.registerTool(
    'memory_create',
    {
      title: 'Create memory',
      description: `Store a new memory. Before saving a preference, search its space for equivalent rules. Reuse the canonical rule, revise changes, or record reminders via memory_feedback. Use memory_merge for confirmed duplicates. ${preferenceFormat} A logicalKey is unique and immutable within its space. Use a unique idempotencyKey per create in a space. Reuse it only for the same actor and original payload. Semantic indexing runs in the background unless waitForIndex is true.`,
      inputSchema: toolInputSchemas.memory_create,
      outputSchema: toolOutputSchemas.memory_create,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false },
    },
    async ({ logicalKey, actorId, waitForIndex, ...args }) => {
      const revisionInput = toMemoryInput(args);
      access.requireActiveSpace(revisionInput.spaceId ?? 'default', 'write');
      const input: MemoryCreateInput = logicalKey
        ? { ...revisionInput, logicalKey }
        : revisionInput;
      try {
        const memory = await service.createMemory(
          input,
          access.actor(actorId) ?? null,
          waitForIndex,
        );
        return writeResult(memory);
      } catch (error) {
        if (!(error instanceof MemoryIdentityConflictError)) throw error;
        return errorResult({
          error: 'logical-key-conflict',
          message: error.message,
          ...error.details,
          nextAction: 'Read the canonical memory and revise it instead of creating a duplicate.',
        });
      }
    },
  );

  server.registerTool(
    'memory_revise',
    {
      title: 'Revise memory',
      description: `Send full content. Omitted populated fields require mode "preserve" (keep) or "replace" (clear). Supplied fields replace whole values. For unchanged preferences use memory_feedback. ${preferenceFormat} Indexing is async unless waitForIndex is true.`,
      inputSchema: toolInputSchemas.memory_revise,
      outputSchema: toolOutputSchemas.memory_revise,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false },
    },
    async ({ memoryId, expectedRevisionId, actorId, waitForIndex, mode, ...args }) => {
      access.requireMemory(memoryId, 'write');
      const memory = await service.reviseMemory(
        memoryId,
        { ...toMemoryInput(args), ...(mode && { mode }) },
        expectedRevisionId,
        access.actor(actorId) ?? null,
        waitForIndex,
      );
      return writeResult(memory);
    },
  );

  server.registerTool(
    'memory_merge',
    {
      title: 'Merge duplicate memories',
      description:
        'Archive and redirect confirmed same-space duplicates. Read both first. Merge preferences only when rule, scope and exceptions agree. Preserve unique details on the canonical record before merging. Feedback stays with its original revision.',
      inputSchema: toolInputSchemas.memory_merge,
      outputSchema: toolOutputSchemas.memory_merge,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false },
    },
    async (args) => {
      access.requireMemory(args.canonicalMemoryId, 'manage');
      for (const duplicate of args.duplicates) {
        access.requireMemory(duplicate.memoryId, 'manage');
      }
      const actorId = access.actor(args.actorId);
      const merge = service.mergeMemories({
        canonicalMemoryId: args.canonicalMemoryId,
        expectedCanonicalRevisionId: args.expectedCanonicalRevisionId,
        duplicates: args.duplicates,
        ...(actorId ? { actorId } : {}),
        ...(args.reason ? { reason: args.reason } : {}),
        ...(args.metadata ? { metadata: args.metadata } : {}),
        ...(args.idempotencyKey ? { idempotencyKey: args.idempotencyKey } : {}),
      });
      return result(mergeAcknowledgement(merge), [memoryResourceUri(merge.canonicalMemory)]);
    },
  );
}

export function registerLifecycleTools(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'memory_archive',
    {
      title: 'Archive memory',
      description:
        'Hide recoverable information from normal recall. Use memory_delete only for permanent erasure.',
      inputSchema: toolInputSchemas.memory_archive,
      outputSchema: toolOutputSchemas.memory_archive,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true },
    },
    async ({ memoryId }) => {
      access.requireMemory(memoryId, 'write');
      return result(lifecycleAcknowledgement(service.setState(memoryId, 'archived')));
    },
  );

  server.registerTool(
    'memory_restore',
    {
      title: 'Restore archived memory',
      description:
        'Return an archived memory to normal recall without changing its content. Merged duplicates remain archived.',
      inputSchema: toolInputSchemas.memory_restore,
      outputSchema: toolOutputSchemas.memory_restore,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true },
    },
    async ({ memoryId }) => {
      access.requireMemory(memoryId, 'write');
      return result(lifecycleAcknowledgement(service.setState(memoryId, 'active')));
    },
  );

  server.registerTool(
    'memory_delete',
    {
      title: 'Permanently delete memory',
      description:
        'Irreversibly erase a memory and its related data, including links and merge redirects. Merged duplicates remain archived.',
      inputSchema: toolInputSchemas.memory_delete,
      outputSchema: toolOutputSchemas.memory_delete,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true },
    },
    async ({ memoryId }) => {
      const existingSpaceId = service.memorySpaceId(memoryId);
      if (existingSpaceId !== null) {
        access.requireSpace(existingSpaceId, 'manage', true);
      }
      service.deleteMemory(memoryId);
      return result(deletionAcknowledgement(memoryId));
    },
  );
}

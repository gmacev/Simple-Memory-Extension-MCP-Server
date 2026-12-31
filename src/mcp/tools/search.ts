import type { McpServer } from '@modelcontextprotocol/server';
import type { ToolContext } from '../access.js';
import { toolInputSchemas } from '../input-schemas.js';
import { toolOutputSchemas } from '../output-schemas.js';
import { compactSearch, result } from '../presenters.js';

export function registerSearchTool(server: McpServer, { service, access }: ToolContext) {
  server.registerTool(
    'memory_search',
    {
      title: 'Search memories',
      description:
        'Search memories by text, meaning, or time. For missing applicable rules pass matching preferenceTopics together to memory_list in that space. preferenceCount is the eligible space total. reiterationCount reports explicit reminders for this revision, not priority. For a known label, error message, or quotation, use mode "phrase" to find the literal wording in original memory content. For routine recall, pass known spaceIds and use topK 3–5. Verify facts in excerpts or with memory_get.',
      inputSchema: toolInputSchemas.memory_search,
      outputSchema: toolOutputSchemas.memory_search,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    },
    async (args) => {
      const requestedSpaceIds = args.spaceIds?.length ? args.spaceIds : undefined;
      if (requestedSpaceIds) {
        for (const spaceId of requestedSpaceIds) {
          access.requireActiveSpace(spaceId, 'read');
        }
      }
      const readableRelationSpaceIds = access.readableSpaceIds();
      const authorizedSpaceIds = requestedSpaceIds ?? readableRelationSpaceIds;
      const searchOptions = {
        preferRuleExcerpt: !args.includeEvidence && !args.explain && !args.includeMatch,
        query: args.query,
        ...(authorizedSpaceIds !== undefined ? { spaceIds: authorizedSpaceIds } : {}),
        ...(args.states ? { states: args.states } : {}),
        ...(args.kinds ? { kinds: args.kinds } : {}),
        ...(args.tags ? { tags: args.tags } : {}),
        ...(args.minConfidence !== undefined ? { minConfidence: args.minConfidence } : {}),
        ...(args.minSalience !== undefined ? { minSalience: args.minSalience } : {}),
        ...(args.topK ? { topK: args.topK } : {}),
        ...(args.mode ? { mode: args.mode } : {}),
        ...(args.atTime ? { atTime: args.atTime } : {}),
        ...(args.validAt ? { validAt: args.validAt } : {}),
        ...(args.timeWindows ? { timeWindows: args.timeWindows } : {}),
        ...(args.expandRelations !== undefined ? { expandRelations: args.expandRelations } : {}),
        ...(readableRelationSpaceIds !== undefined
          ? { relationSpaceIds: readableRelationSpaceIds }
          : {}),
        ...(args.includeSourceMetadata !== undefined
          ? { includeSourceMetadata: args.includeSourceMetadata }
          : {}),
        ...(args.includeMatch ? { includeMatch: true } : {}),
      };
      const response = await service.search(searchOptions);
      const payload = compactSearch(response, {
        explain: args.explain ?? false,
        includeEvidence: args.includeEvidence ?? false,
        includeSourceMetadata: args.includeSourceMetadata ?? false,
      });
      const spaceId = requestedSpaceIds?.length === 1 ? requestedSpaceIds[0] : undefined;
      const preferencesOnly = args.kinds?.length === 1 && args.kinds[0] === 'user-preference';
      if (
        spaceId &&
        (preferencesOnly || (!args.kinds && spaceId !== 'default')) &&
        !response.temporal &&
        !args.atTime &&
        !args.validAt &&
        !args.timeWindows &&
        !args.states &&
        !args.tags &&
        args.minConfidence === undefined &&
        args.minSalience === undefined &&
        args.mode !== 'phrase' &&
        !args.explain &&
        !args.includeEvidence &&
        !args.includeSourceMetadata &&
        !args.includeMatch
      ) {
        const shown = response.results
          .filter(
            ({ memory }) =>
              memory.revision.kind === 'user-preference' && memory.spaceId === spaceId,
          )
          .map(({ memory }) => memory.id);
        const index = service.preferenceIndex(
          spaceId,
          shown,
          preferencesOnly ? undefined : (response.rankedPreferenceIds ?? []),
          response.matchedPreferenceLabels,
        );
        if (index.count > shown.length) payload.preferenceCount = index.count;
        if (index.topics.length) payload.preferenceTopics = index.topics;
      }
      return result(payload);
    },
  );
}

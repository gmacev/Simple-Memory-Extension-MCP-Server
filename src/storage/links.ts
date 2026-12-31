import { randomUUID } from 'node:crypto';
import { stableStringify } from '../domain/json.js';
import type {
  JsonObject,
  MemoryLink,
  MemoryLinkDirection,
  MemoryTraversalEntry,
  MemoryTraversalPathStep,
} from '../domain/types.js';
import type { MemoryReads } from './memory-reads.js';
import { parseObject } from './row-schemas.js';
import type { Spaces } from './spaces.js';
import { transaction } from './sqlite.js';
import type { Row, SqliteSession } from './sqlite-session.js';
import { assertTemporalRange, now, optionalString } from './values.js';

export class Links {
  public constructor(
    private readonly sql: SqliteSession,
    private readonly spaces: Spaces,
    private readonly reads: MemoryReads,
  ) {}

  public linkSpaceIds(linkId: string): { fromSpaceId: string; toSpaceId: string } | null {
    const row = this.sql.getRow(
      'SELECT from_space_id, to_space_id FROM memory_links WHERE id = ?',
      linkId,
    );
    return row
      ? { fromSpaceId: String(row.from_space_id), toSpaceId: String(row.to_space_id) }
      : null;
  }

  public createLink(input: {
    fromMemoryId: string;
    toMemoryId: string;
    relation: string;
    metadata?: JsonObject;
    validFrom?: string;
    validTo?: string;
  }): MemoryLink {
    const from = this.reads.getMemory(input.fromMemoryId);
    const to = this.reads.getMemory(input.toMemoryId);
    if (from.state === 'deleted' || to.state === 'deleted') {
      throw new Error('Deleted memories cannot be linked');
    }
    assertTemporalRange(input.validFrom, input.validTo);
    const relation = input.relation.trim();
    if (!relation) throw new Error('relation must contain non-whitespace text');
    if (relation.toLocaleLowerCase() === 'merged-into') {
      throw new Error('The merged-into relationship is reserved; use memory_merge');
    }
    const metadata = input.metadata ?? {};
    const metadataJson = stableStringify(metadata);
    const validFrom = input.validFrom ?? null;
    const validTo = input.validTo ?? null;
    return transaction(this.sql.database, (): MemoryLink => {
      const existing = this.sql.getRow(
        `SELECT * FROM memory_links
         WHERE from_space_id = ? AND to_space_id = ?
           AND from_memory_id = ? AND to_memory_id = ?
           AND relation = ? COLLATE NOCASE AND metadata_json = ?
           AND valid_from IS ? AND valid_to IS ? AND deleted_at IS NULL
         ORDER BY created_at, id LIMIT 1`,
        from.spaceId,
        to.spaceId,
        from.id,
        to.id,
        relation,
        metadataJson,
        validFrom,
        validTo,
      );
      if (existing) return this.linkFromRow(existing);
      const link: MemoryLink = {
        id: randomUUID(),
        spaceId: from.spaceId,
        fromMemoryId: from.id,
        toMemoryId: to.id,
        relation,
        metadata,
        validFrom,
        validTo,
        createdAt: now(),
        deletedAt: null,
      };
      this.sql.database
        .prepare(
          `INSERT INTO memory_links(
            id, space_id, from_space_id, to_space_id, from_memory_id, to_memory_id,
            relation, metadata_json, valid_from, valid_to, created_at, deleted_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`,
        )
        .run(
          link.id,
          link.spaceId,
          from.spaceId,
          to.spaceId,
          link.fromMemoryId,
          link.toMemoryId,
          link.relation,
          metadataJson,
          link.validFrom,
          link.validTo,
          link.createdAt,
        );
      return link;
    });
  }

  public linkFromRow(row: Row): MemoryLink {
    return {
      id: String(row.id),
      spaceId: String(row.space_id),
      fromMemoryId: String(row.from_memory_id),
      toMemoryId: String(row.to_memory_id),
      relation: String(row.relation),
      metadata: parseObject(row.metadata_json),
      validFrom: optionalString(row.valid_from),
      validTo: optionalString(row.valid_to),
      createdAt: String(row.created_at),
      deletedAt: optionalString(row.deleted_at),
    };
  }

  public unlink(linkId: string): MemoryLink {
    const existing = this.sql.getRow('SELECT * FROM memory_links WHERE id = ?', linkId);
    if (!existing) {
      if (this.sql.getRow('SELECT 1 FROM memory_redirect_events WHERE id = ?', linkId)) {
        throw new Error('Merge redirects cannot be unlinked');
      }
      throw new Error(`Link not found: ${linkId}`);
    }
    this.spaces.assertSpace(String(existing.from_space_id));
    if (String(existing.to_space_id) !== String(existing.from_space_id)) {
      this.spaces.assertSpace(String(existing.to_space_id));
    }
    if (existing.deleted_at !== null) return this.linkFromRow(existing);
    this.sql.database
      .prepare('UPDATE memory_links SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL')
      .run(now(), linkId);
    const row = this.sql.requireRow('SELECT * FROM memory_links WHERE id = ?', linkId);
    return this.linkFromRow(row);
  }

  public linksFor(
    memoryId: string,
    atTime = now(),
    limit = 100,
    readableSpaceIds?: string[],
  ): MemoryLink[] {
    const boundedLimit = Math.max(1, Math.min(limit, 1_000));
    return (
      this.linksForMany(
        [memoryId],
        {
          atTime,
          relations: [],
          direction: 'both',
          ...(readableSpaceIds !== undefined ? { readableSpaceIds } : {}),
        },
        boundedLimit,
      ).linksByMemoryId.get(memoryId) ?? []
    ).slice(0, boundedLimit);
  }

  private redirectLinksForMany(
    memoryIds: string[],
    options: {
      atTime: string;
      relations: string[];
      direction: MemoryLinkDirection;
      readableSpaceIds?: string[];
    },
    maxRows?: number,
  ): MemoryLink[] {
    if (memoryIds.length === 0) return [];
    if (
      options.relations.length > 0 &&
      !options.relations.some((relation) => relation.toLocaleLowerCase() === 'merged-into')
    ) {
      return [];
    }
    const placeholders = memoryIds.map(() => '?').join(',');
    const endpointClause =
      options.direction === 'outgoing'
        ? `redirect.source_memory_id IN (${placeholders})`
        : options.direction === 'incoming'
          ? `redirect.canonical_memory_id IN (${placeholders})`
          : `(redirect.source_memory_id IN (${placeholders})
             OR redirect.canonical_memory_id IN (${placeholders}))`;
    const endpointParameters =
      options.direction === 'both' ? [...memoryIds, ...memoryIds] : memoryIds;
    const readableSpaceClause =
      options.readableSpaceIds === undefined
        ? ''
        : `AND source.space_id IN (${options.readableSpaceIds.map(() => '?').join(',')})`;
    return this.sql
      .allRows(
        `SELECT redirect.*, source.space_id,
              operation.actor_id AS merge_actor_id,
              operation.reason AS merge_reason,
              operation.metadata_json AS merge_metadata_json
       FROM memory_redirect_events redirect
       JOIN memories source ON source.id = redirect.source_memory_id
       JOIN spaces source_space ON source_space.id = source.space_id AND source_space.deleted_at IS NULL
       JOIN memory_merge_operations operation ON operation.id = redirect.operation_id
       WHERE ${endpointClause}
         ${readableSpaceClause}
         AND redirect.created_at <= ?
         AND NOT EXISTS (
           SELECT 1 FROM memory_redirect_events newer
           WHERE newer.source_memory_id = redirect.source_memory_id
             AND newer.created_at <= ?
             AND (
               newer.created_at > redirect.created_at
               OR (newer.created_at = redirect.created_at AND newer.id > redirect.id)
             )
         )
       ORDER BY redirect.created_at, redirect.id
       ${maxRows === undefined ? '' : 'LIMIT ?'}`,
        ...endpointParameters,
        ...(options.readableSpaceIds ?? []),
        options.atTime,
        options.atTime,
        ...(maxRows === undefined ? [] : [maxRows]),
      )
      .map((row) => {
        const metadata: JsonObject = {
          mergeOperationId: String(row.operation_id),
          direct: Number(row.direct) === 1,
        };
        const actorId = optionalString(row.merge_actor_id);
        const reason = optionalString(row.merge_reason);
        const operationMetadata = parseObject(row.merge_metadata_json);
        if (actorId) metadata.actorId = actorId;
        if (reason) metadata.reason = reason;
        if (Object.keys(operationMetadata).length > 0)
          metadata.operationMetadata = operationMetadata;
        return {
          id: String(row.id),
          spaceId: String(row.space_id),
          fromMemoryId: String(row.source_memory_id),
          toMemoryId: String(row.canonical_memory_id),
          relation: 'merged-into',
          metadata,
          validFrom: null,
          validTo: null,
          createdAt: String(row.created_at),
          deletedAt: null,
        };
      });
  }

  private linksForMany(
    memoryIds: string[],
    options: {
      atTime: string;
      relations: string[];
      direction: MemoryLinkDirection;
      readableSpaceIds?: string[];
    },
    maxRows: number,
  ): { linksByMemoryId: Map<string, MemoryLink[]>; truncated: boolean } {
    const linksByMemoryId = new Map<string, MemoryLink[]>(
      memoryIds.map((memoryId) => [memoryId, []]),
    );
    if (memoryIds.length === 0 || options.readableSpaceIds?.length === 0) {
      return { linksByMemoryId, truncated: false };
    }
    const boundedMaxRows = Math.max(1, Math.min(maxRows, 20_000));
    const placeholders = memoryIds.map(() => '?').join(',');
    const readablePlaceholders = options.readableSpaceIds?.map(() => '?').join(',');
    const readableFrom = readablePlaceholders
      ? ` AND from_memory.space_id IN (${readablePlaceholders})`
      : '';
    const readableTo = readablePlaceholders
      ? ` AND to_memory.space_id IN (${readablePlaceholders})`
      : '';
    const endpointClause =
      options.direction === 'outgoing'
        ? `link.from_memory_id IN (${placeholders})${readableTo}`
        : options.direction === 'incoming'
          ? `link.to_memory_id IN (${placeholders})${readableFrom}`
          : `((link.from_memory_id IN (${placeholders})${readableTo})
             OR (link.to_memory_id IN (${placeholders})${readableFrom}))`;
    const endpointParameters =
      options.direction === 'both'
        ? [
            ...memoryIds,
            ...(options.readableSpaceIds ?? []),
            ...memoryIds,
            ...(options.readableSpaceIds ?? []),
          ]
        : [...memoryIds, ...(options.readableSpaceIds ?? [])];
    const relationClause =
      options.relations.length > 0
        ? `AND link.relation COLLATE NOCASE IN (${options.relations.map(() => '?').join(',')})`
        : '';
    const rows = this.sql.allRows(
      `SELECT link.*
       FROM memory_links link
       JOIN memories from_memory ON from_memory.id = link.from_memory_id
       JOIN memories to_memory ON to_memory.id = link.to_memory_id
       JOIN spaces from_space ON from_space.id = from_memory.space_id AND from_space.deleted_at IS NULL
       JOIN spaces to_space ON to_space.id = to_memory.space_id AND to_space.deleted_at IS NULL
       WHERE ${endpointClause}
         AND link.created_at <= ?
         AND (link.deleted_at IS NULL OR link.deleted_at > ?)
         AND (link.valid_from IS NULL OR link.valid_from <= ?)
         AND (link.valid_to IS NULL OR link.valid_to > ?)
         ${relationClause}
       ORDER BY link.created_at, link.id
       LIMIT ?`,
      ...endpointParameters,
      options.atTime,
      options.atTime,
      options.atTime,
      options.atTime,
      ...options.relations,
      boundedMaxRows + 1,
    );
    const redirects = this.redirectLinksForMany(memoryIds, options, boundedMaxRows + 1);
    const links = rows.map((row) => this.linkFromRow(row));
    links.push(...redirects);
    links.sort(
      (left, right) =>
        left.createdAt.localeCompare(right.createdAt) || left.id.localeCompare(right.id),
    );
    const truncated =
      rows.length > boundedMaxRows ||
      redirects.length > boundedMaxRows ||
      links.length > boundedMaxRows;
    for (const link of links.slice(0, boundedMaxRows)) {
      if (options.direction !== 'incoming' && linksByMemoryId.has(link.fromMemoryId)) {
        linksByMemoryId.get(link.fromMemoryId)?.push(link);
      }
      if (
        options.direction !== 'outgoing' &&
        link.toMemoryId !== link.fromMemoryId &&
        linksByMemoryId.has(link.toMemoryId)
      ) {
        linksByMemoryId.get(link.toMemoryId)?.push(link);
      }
    }
    return { linksByMemoryId, truncated };
  }

  public traverseCandidates(options: {
    memoryId: string;
    maxDepth: number;
    atTime: string;
    relations: string[];
    direction: MemoryLinkDirection;
    maxResults: number;
    readableSpaceIds?: string[];
  }): { items: MemoryTraversalEntry[]; truncated: boolean } {
    this.reads.getMemory(options.memoryId, { atTime: options.atTime });
    const discoveries: Array<{
      memoryId: string;
      depth: number;
      via: MemoryLink | null;
      path: MemoryTraversalPathStep[];
    }> = [{ memoryId: options.memoryId, depth: 0, via: null, path: [] }];
    const paths = new Map<string, MemoryTraversalPathStep[]>([[options.memoryId, []]]);
    const visited = new Set([options.memoryId]);
    let frontier = [options.memoryId];
    const targetCount = Math.max(1, options.maxResults) + 1;
    let stoppedAtLimit = false;

    traversal: for (let depth = 1; depth <= options.maxDepth; depth += 1) {
      const next: string[] = [];
      const remaining = Math.max(1, targetCount - discoveries.length);
      const edgeBudget = Math.min(Math.max(remaining * 4, 100), 20_000);
      const linkPage = this.linksForMany(frontier, options, edgeBudget);
      for (const sourceId of frontier) {
        for (const link of linkPage.linksByMemoryId.get(sourceId) ?? []) {
          const outgoing = link.fromMemoryId === sourceId;
          const adjacent = outgoing ? link.toMemoryId : link.fromMemoryId;
          if (visited.has(adjacent)) continue;
          visited.add(adjacent);
          next.push(adjacent);
          const step: MemoryTraversalPathStep = {
            link,
            direction: outgoing ? 'outgoing' : 'incoming',
          };
          const path = [...(paths.get(sourceId) ?? []), step];
          paths.set(adjacent, path);
          discoveries.push({ memoryId: adjacent, depth, via: link, path });
          if (discoveries.length >= targetCount) {
            stoppedAtLimit = true;
            break traversal;
          }
        }
      }
      if (linkPage.truncated) {
        stoppedAtLimit = true;
        break;
      }
      frontier = next;
      if (frontier.length === 0) break;
    }

    const selected = discoveries.slice(0, options.maxResults);
    const records = this.reads.getMemoriesByIdsAtTime(
      selected.map((entry) => entry.memoryId),
      options.atTime,
    );
    return {
      items: selected.flatMap((entry) => {
        const memory = records.get(entry.memoryId);
        return memory ? [{ memory, depth: entry.depth, via: entry.via, path: entry.path }] : [];
      }),
      truncated: stoppedAtLimit,
    };
  }
}

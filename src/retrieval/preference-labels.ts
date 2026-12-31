import type { RankedSegment } from '../storage/candidate-queries.js';

export function labelIndex(path: string): number | undefined {
  const match = /^\$\/appliesTo\/(\d+)$/u.exec(path);
  return match ? Number(match[1]) : undefined;
}

// Label zero is the author's default. In the local paraphrase pilot, very
// close L2 matches frequently changed it to an unrelated sibling.
const MIN_RELATIVE_LEAD = 0.03;

export function preferredAliases(
  preferences: readonly Pick<RankedSegment, 'revisionId' | 'path'>[],
  semantic: readonly Pick<RankedSegment, 'revisionId' | 'path' | 'rankValue'>[] | undefined,
): Map<string, number> {
  const matches = new Map<string, number>();
  for (const { revisionId, path } of preferences) {
    const index = labelIndex(path);
    if (index !== undefined && index > 0) matches.set(revisionId, index);
  }
  // Lexical-only searches have no distances. Keep their matched field.
  if (!semantic?.length || !matches.size) return matches;
  const primary = new Map<string, number>();
  const alternate = new Map<string, number>();
  for (const { revisionId, path, rankValue } of semantic) {
    const selected = matches.get(revisionId);
    if (selected === undefined) continue;
    const index = labelIndex(path);
    if (index === 0) primary.set(revisionId, rankValue);
    if (index === selected) alternate.set(revisionId, rankValue);
  }
  // A missing primary is outside the returned nearest-neighbour window.
  // Its last distance gives a conservative lower bound.
  const cutoff = semantic.at(-1)?.rankValue ?? 0;
  for (const id of matches.keys()) {
    const distance = alternate.get(id);
    if (distance === undefined || distance >= (primary.get(id) ?? cutoff) * (1 - MIN_RELATIVE_LEAD))
      matches.delete(id);
  }
  return matches;
}

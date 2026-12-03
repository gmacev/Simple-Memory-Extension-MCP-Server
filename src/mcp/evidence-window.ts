import type { MemoryRevision } from '../domain/types.js';

function fieldText(revision: MemoryRevision, path: string): string | undefined {
  const [root, ...parts] = path.split('/');
  const fields: Record<string, unknown> = {
    $: revision.content,
    metadata: revision.metadata,
    sources: revision.sources,
  };
  let value: unknown = Object.hasOwn(fields, root ?? '') ? fields[root ?? ''] : undefined;
  for (const part of parts) {
    const key = part.replaceAll('~1', '/').replaceAll('~0', '~');
    if (Array.isArray(value) && !/^(?:0|[1-9]\d*)$/u.test(key)) {
      return undefined;
    }
    value =
      value && typeof value === 'object' && Object.hasOwn(value, key)
        ? Object.getOwnPropertyDescriptor(value, key)?.value
        : undefined;
  }
  if (value === undefined || (value !== null && typeof value === 'object')) {
    return undefined;
  }
  return String(value);
}

function characterBoundary(text: string, offset: number): number {
  const unit = text.charCodeAt(offset);
  const previous = text.charCodeAt(offset - 1);
  return unit >= 0xdc00 && unit <= 0xdfff && previous >= 0xd800 && previous <= 0xdbff
    ? offset - 1
    : offset;
}

function sliceWindow(text: string, offset: number, maxChars: number) {
  const start = characterBoundary(text, Math.min(offset, text.length));
  const end = characterBoundary(text, Math.min(start + maxChars, text.length));
  return { text: text.slice(start, end), start, end, totalChars: text.length };
}

export function evidenceWindow(
  revision: MemoryRevision,
  options: {
    path: string;
    anchor: string | undefined;
    offset: number | undefined;
    maxChars: number | undefined;
  },
) {
  const text = fieldText(revision, options.path);
  if (text === undefined) throw new Error('Evidence path does not identify a stored scalar field');
  const maxChars = options.maxChars ?? 1_200;
  const escapedAnchor = options.anchor?.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
  const match = escapedAnchor === undefined ? null : new RegExp(escapedAnchor, 'iu').exec(text);
  const offset = options.offset ?? Math.max(0, (match?.index ?? 0) - Math.floor(maxChars / 3));
  return {
    ...sliceWindow(text, offset, maxChars),
    ...(options.anchor === undefined ? {} : { anchorMatched: match !== null }),
  };
}

export function matchedEvidenceWindow(
  revision: MemoryRevision,
  segment: { path: string; text: string },
  offset: number | undefined,
  maxChars = 4_800,
) {
  const header = [
    revision.title ? `Title: ${revision.title}` : '',
    revision.kind ? `Kind: ${revision.kind}` : '',
    revision.tags.length ? `Tags: ${revision.tags.join(', ')}` : '',
  ]
    .filter(Boolean)
    .join('\n');
  const prefix = `${header ? `${header}\n` : ''}${segment.path}:`;
  const part = segment.text.startsWith(prefix)
    ? segment.text.slice(prefix.length).trim()
    : segment.text;
  const original = fieldText(revision, segment.path);
  if (original !== undefined && part.length > 0) {
    const start = original.indexOf(part);
    if (start >= 0 && original.indexOf(part, start + 1) < 0) {
      return { source: 'original', ...sliceWindow(original, offset ?? start, maxChars) };
    }
  }
  return { source: 'indexed', ...sliceWindow(part, offset ?? 0, maxChars) };
}

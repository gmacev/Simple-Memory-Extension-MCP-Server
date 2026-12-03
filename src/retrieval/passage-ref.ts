import { createHash } from 'node:crypto';

export function passageRef(segmentId: string, path: string, text: string): string {
  const ordinal = segmentId.slice(segmentId.lastIndexOf(':') + 1);
  const hash = createHash('sha256').update(path).update('\0').update(text).digest('hex');
  return `${ordinal}:${hash}`;
}

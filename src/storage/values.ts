export function now(): string {
  return new Date().toISOString();
}

export function normalizeTags(tags: string[] | undefined): string[] {
  return [...new Set((tags ?? []).map((tag) => tag.trim().toLowerCase()).filter(Boolean))].sort();
}

export function float32Buffer(vector: ArrayLike<number>): Buffer {
  if (vector instanceof Float32Array) {
    return Buffer.from(vector.buffer, vector.byteOffset, vector.byteLength);
  }
  const values = Float32Array.from(vector);
  return Buffer.from(values.buffer, values.byteOffset, values.byteLength);
}

export function optionalNumber(value: unknown): number | null {
  return typeof value === 'number' ? value : null;
}

export function optionalString(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

export function assertTemporalRange(
  validFrom: string | undefined,
  validTo: string | undefined,
): void {
  if (validFrom && validTo && validFrom >= validTo) {
    throw new Error('validFrom must be earlier than validTo');
  }
}

export function normalizeLogicalKey(logicalKey: string | undefined): string | null {
  const normalized = logicalKey?.normalize('NFKC').trim();
  return normalized ? normalized : null;
}

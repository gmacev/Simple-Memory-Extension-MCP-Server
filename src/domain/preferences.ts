import type { MemoryInput, MemoryRevision } from './types.js';

export function validTopic(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    value.length <= 56 &&
    value.trim() === value &&
    !/[\r\n\u2028\u2029]/u.test(value) &&
    !value.includes(String.fromCharCode(0))
  );
}

function validLabels(value: unknown): value is string[] {
  return (
    Array.isArray(value) &&
    value.length >= 1 &&
    value.length <= 3 &&
    value.every(validTopic) &&
    new Set(value).size === value.length
  );
}

// Validate the final kind after revision mode resolution. Never infer that
// applicability survived a change of rule, even when mode is preserve.
export function validatePreference(input: MemoryInput, previous?: MemoryRevision): void {
  if (input.kind !== 'user-preference') return;
  const { content } = input;
  if (
    content &&
    typeof content === 'object' &&
    !Array.isArray(content) &&
    typeof content.rule === 'string' &&
    content.rule.trim() &&
    validLabels(content.appliesTo)
  )
    return;
  const prior = previous?.content;
  const labels =
    previous?.kind === 'user-preference' &&
    prior &&
    typeof prior === 'object' &&
    !Array.isArray(prior)
      ? prior.appliesTo
      : undefined;
  const hint = validLabels(labels)
    ? ` Previous labels (reuse only if still applicable): ${JSON.stringify(labels)}`
    : '';
  throw new Error(
    `user-preference requires a nonempty content.rule string and content.appliesTo with 1–3 distinct trimmed single-line action phrases (max 56 characters each).${hint}`,
  );
}

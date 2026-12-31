import * as z from 'zod/v4';
import type { JsonObject } from '../domain/types.js';

const contentFeedbackSignals = [
  'verified',
  'correct',
  'incorrect',
  'stale',
  'contradicted',
] as const;
const retrievalFeedbackSignals = ['relevant', 'irrelevant', 'helpful', 'not_helpful'] as const;
export const memoryStateSchema = z.enum(['active', 'archived', 'deleted']);
export const memoryIndexStatusSchema = z.enum(['pending', 'ready', 'lexical-only', 'failed']);
export const generationStatusSchema = z.enum(['pending', 'running', 'complete', 'failed']);
export const contentFeedbackSignalSchema = z.enum(contentFeedbackSignals);
export const retrievalFeedbackSignalSchema = z.enum(retrievalFeedbackSignals);
export const feedbackScopeSchema = z.enum(['content', 'retrieval']);
export const feedbackActorTypeSchema = z.enum(['user', 'agent', 'system', 'external']);
export const storedFeedbackScopeSchema = z.enum(['legacy', 'content', 'retrieval']);

export function parseObject(value: unknown): JsonObject {
  if (typeof value !== 'string') return {};
  return z.record(z.string(), z.json()).parse(JSON.parse(value));
}

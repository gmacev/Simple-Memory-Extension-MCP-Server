import { createHash } from 'node:crypto';
import type { AppConfig } from '../config.js';
import { stableStringify } from '../domain/json.js';

export interface EmbeddingIndexProfile {
  provider: string;
  model: string;
  modelRevision: string;
  dimensions: number;
  instructionHash: string;
}

export interface EmbeddingGenerationProgress {
  id: string;
  status: 'pending' | 'running' | 'complete' | 'failed';
  isCurrent: boolean;
  total: number;
  completed: number;
  pending: number;
  running: number;
  failed: number;
  requiresRebuild: boolean;
}

export function embeddingProfileId(input: EmbeddingIndexProfile): string {
  return createHash('sha256')
    .update(
      stableStringify({
        dimensions: input.dimensions,
        instructionHash: input.instructionHash,
        model: input.model,
        modelRevision: input.modelRevision,
        provider: input.provider,
      }),
    )
    .digest('hex');
}

export function configuredEmbeddingProfile(config: AppConfig): EmbeddingIndexProfile {
  return {
    provider: 'huggingface',
    model: config.embeddingModel,
    modelRevision: config.embeddingRevision,
    dimensions: config.embeddingDimension,
    instructionHash: createHash('sha256').update(config.queryInstruction).digest('hex'),
  };
}

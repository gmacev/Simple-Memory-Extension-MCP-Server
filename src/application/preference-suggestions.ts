import type { JsonValue, MemoryRecord } from '../domain/types.js';
import { flatten, searchableProjection } from '../indexing/projector.js';
import type { ModelClient } from '../models/model-client.js';
import { embeddingProfileId, type MemoryStore } from '../storage/memory-store.js';

function ruleText(content: JsonValue): string {
  if (typeof content === 'string') return content.trim();
  if (!content || typeof content !== 'object') return '';
  if (!Array.isArray(content) && typeof content.rule === 'string' && content.rule.trim()) {
    return content.rule.trim();
  }
  // Older preferences can be arrays or objects with arbitrary field names.
  return flatten(content)
    .map((field) => field.text)
    .join(' ')
    .trim();
}

function cosine(a: Float32Array, b: Float32Array | undefined): number {
  if (!b || b.length !== a.length) return 0;
  let dot = 0,
    left = 0,
    right = 0;
  for (let i = 0; i < a.length; i++) {
    const x = a[i] ?? 0;
    const y = b[i] ?? 0;
    dot += x * y;
    left += x * x;
    right += y * y;
  }
  return dot / Math.sqrt(left * right);
}

export async function preferenceSuggestions(
  memory: MemoryRecord,
  store: MemoryStore,
  models: ModelClient,
  signal: AbortSignal,
) {
  const rule = ruleText(memory.revision.content);
  if (!rule || !store.acceptsEmbeddingProfile()) return [];
  const [document, current] = await models.embedDocuments([
    searchableProjection(memory.revision).slice(0, 2000),
    rule.slice(0, 1000),
  ]);
  if (signal.aborted || !document || !current) return [];
  const profile = await models.embeddingProfile();
  if (profile.embedding_dimension !== document.length || signal.aborted) return [];
  const profileId = embeddingProfileId({
    provider: 'huggingface',
    model: profile.embedding_model,
    modelRevision: profile.embedding_revision,
    dimensions: document.length,
    instructionHash: profile.query_instruction_hash,
  });
  if (!store.acceptsEmbeddingProfile(profileId)) return [];
  const hits = await store.readCandidates({
    kind: 'semantic',
    vector: document,
    filters: { spaceIds: [memory.spaceId], kinds: ['user-preference'] },
    limit: 12,
    modelProfileId: profileId,
  });
  if (signal.aborted) return [];
  const seen = new Set([memory.id]);
  const peers = [];
  for (const hit of hits) {
    if (seen.has(hit.memoryId)) continue;
    const peer = store.getMemory(hit.memoryId);
    if (
      peer.revision.id !== hit.revisionId ||
      peer.spaceId !== memory.spaceId ||
      peer.state !== 'active' ||
      peer.revision.kind !== 'user-preference'
    )
      continue;
    seen.add(peer.id);
    const text = ruleText(peer.revision.content);
    if (text)
      peers.push({
        id: peer.id,
        revisionId: hit.revisionId,
        title: peer.revision.title,
        text: text.slice(0, 1000),
        similarity: 1 - hit.rankValue ** 2 / 2,
      });
    if (peers.length === 8) break;
  }
  if (!peers[0] || peers[0].similarity < 0.6) return [];
  const vectors = await models.embedDocuments(peers.map((peer) => peer.text));
  if (signal.aborted || !store.acceptsEmbeddingProfile(profileId)) return [];
  const saved = store.getMemory(memory.id);
  if (saved.state !== 'active' || saved.revision.id !== memory.revision.id) return [];
  // Compare obligations independently of shared titles and metadata. Raise the
  // floor in crowded topics, where multiple rules naturally sound similar.
  const ranked = peers
    .map((peer, i) => ({ ...peer, score: cosine(current, vectors[i]) }))
    .sort((a, b) => b.score - a.score);
  const third = ranked[2]?.score;
  const floor = third === undefined ? 0.65 : Math.max(0.55, Math.min(0.75, third + 0.2));
  return ranked
    .filter((peer) => {
      if (!(peer.score >= floor && peer.similarity >= 0.6)) return false;
      const latest = store.getMemory(peer.id);
      return latest.state === 'active' && latest.revision.id === peer.revisionId;
    })
    .slice(0, 2)
    .map((peer) => ({
      id: peer.id,
      title: peer.title?.slice(0, 100) ?? '',
      preview: peer.text.slice(0, 160),
    }));
}

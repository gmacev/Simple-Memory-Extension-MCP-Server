import assert from 'node:assert/strict';
import { MemoryService } from '../dist/application/memory-service.js';

const rule = 'Prieš diegimą sukurk atsarginę kopiją.';
const vector = Float32Array.of(1, 0);
function preference(id, content, spaceId = 'default', kind = 'user-preference') {
  return {
    id,
    spaceId,
    state: 'active',
    revision: { id, content, kind, title: null, metadata: {}, tags: [], sources: [] },
  };
}
const current = preference('current', { rule });
const candidates = [
  current,
  preference('other', rule, 'project'),
  preference('fact', rule, 'default', 'fact'),
  { ...preference('old', rule), state: 'archived' },
  preference('legacy', rule),
  preference('object', { instructions: [rule] }),
  preference('third', { rule }),
  preference('unrelated', 'different'),
];
const records = new Map(candidates.map((x) => [x.id, x]));
const store = {
  vectorAvailable: true,
  acceptsEmbeddingProfile: () => true,
  getMemory: (id) => records.get(id),
  semanticCandidates: (_, filters) => {
    assert.deepEqual(filters, { spaceIds: ['default'], kinds: ['user-preference'] });
    return candidates.map((x) => ({ memoryId: x.id, revisionId: x.id, rankValue: 0 }));
  },
};
let calls = 0;
const models = {
  embeddingProfile: async () => ({
    embedding_dimension: 2,
    embedding_model: 'test',
    embedding_revision: 'v1',
    query_instruction_hash: 'test-hash',
  }),
  embedDocuments: async (texts) => {
    calls++;
    return texts.map((t) => (t === 'different' ? Float32Array.of(0, 1) : vector));
  },
};
let warnings = 0;
const service = new MemoryService({ modelsEnabled: true }, store, null, null, models, {
  warn: () => warnings++,
});
assert.deepEqual(await service.relatedPreferences(records.get('fact')), []);
assert.equal(calls, 0);
for (const content of [{ rule }, rule, { instructions: [rule] }]) {
  const results = await service.relatedPreferences(preference('current', content));
  assert.deepEqual(
    results.map((x) => x.id),
    ['legacy', 'object'],
  );
  assert.equal(results[0].preview, rule);
}
records.get('third').state = 'archived';
records.get('object').revision.id = 'new';
assert.deepEqual(
  (await service.relatedPreferences(current)).map((x) => x.id),
  ['legacy'],
);
// A peer or the saved record may change while the second model batch is running.
const embed = models.embedDocuments;
for (const id of ['legacy', 'current']) {
  const started = Promise.withResolvers();
  const resume = Promise.withResolvers();
  let batches = 0;
  models.embedDocuments = async (texts) => {
    if (++batches === 2) {
      started.resolve();
      await resume.promise;
    }
    return embed(texts);
  };
  const pending = service.relatedPreferences(current);
  assert.equal(await Promise.race([started.promise, pending]), undefined, 'Missing second batch');
  const original = records.get(id);
  records.set(id, { ...original, revision: { ...original.revision, id: 'replacement' } });
  resume.resolve();
  assert.deepEqual(await pending, []);
  records.set(id, original);
}

// A late model result must not trigger another stage after the acknowledgement.
const late = Promise.withResolvers();
let profileCalls = 0;
models.embeddingProfile = async () => {
  profileCalls++;
  throw Error('unexpected profile lookup');
};
models.embedDocuments = () => late.promise;
const watchdog = setTimeout(() => assert.fail('Suggestion timeout did not return'), 5000);
try {
  assert.deepEqual(await service.relatedPreferences(current), []);
} finally {
  clearTimeout(watchdog);
}
late.resolve([vector, vector]);
await new Promise((resolve) => setImmediate(resolve));
assert.equal(profileCalls, 0);
assert.equal(warnings, 0);
models.embedDocuments = async () => {
  throw Error('offline');
};
assert.deepEqual(await service.relatedPreferences(current), []);
assert.equal(warnings, 1);
console.log('Preference suggestion probe passed');

import assert from 'node:assert/strict';
import { labelIndex, preferredAliases } from '../dist/retrieval/preference-labels.js';

const row = (revisionId, index, rankValue) => ({
  revisionId,
  path: `$/appliesTo/${index}`,
  rankValue,
});
const hit = row('v1', 1, 0.8);
const strong = [hit, row('v1', 0, 1)];
assert.equal(labelIndex('$/appliesTo/1/child'), undefined);
assert.equal(labelIndex('$/other/appliesTo/1'), undefined);
assert.equal(labelIndex('$/appliesTo/0'), 0);
assert.deepEqual([...preferredAliases([hit], strong)], [['v1', 1]]);
assert.deepEqual([...preferredAliases([hit], undefined)], [['v1', 1]]);
assert.equal(preferredAliases([{ revisionId: 'v1', path: '$/rule' }], strong).size, 0);
assert.equal(preferredAliases([row('v1', 0, 1)], strong).size, 0);
assert.equal(preferredAliases([row('another', 1, 0.8)], strong).size, 0);
assert.equal(preferredAliases([hit], [hit]).size, 0);
assert.equal(preferredAliases([hit], [hit, row('other', 0, 1)]).get('v1'), 1);
for (const scale of [0.1, 1, 1.5]) {
  for (const ratio of [0.5, 0.95, 0.98, 1, 1.05]) {
    const other = row('v1', 2, scale * ratio);
    const hits = [other, row('v1', 0, scale)].sort((a, b) => a.rankValue - b.rankValue);
    assert.equal(preferredAliases([other], hits).get('v1'), ratio < 0.97 ? 2 : undefined);
  }
}
console.log('Preference alias selection passed');

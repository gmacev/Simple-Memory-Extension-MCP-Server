import assert from 'node:assert/strict';

// Use the same live HTTP server, with two writers and a private space each.
export async function checkConcurrentAccess({ token, rpc, call }) {
  const writers = await Promise.all(
    ['alice', 'bob'].map(async (actor, index) => {
      const spaceId = index === 0 ? 'alpha' : 'beta';
      const jwt = await token(actor, 'memory:write', {
        simple_memory_access: { spaces: { [spaceId]: 'write', shared: 'write' } },
      });
      return { actor, spaceId, jwt };
    }),
  );
  const together = (run) => Promise.all(writers.map(run));
  const privateNotes = await together(({ jwt, spaceId }) =>
    call(jwt, 'memory_create', { spaceId, content: 'concurrentprivate', idempotencyKey: 'local' }),
  );
  assert.notEqual(privateNotes[0].id, privateNotes[1].id);
  await together(async ({ jwt, actor }, i) => {
    const own = privateNotes[i];
    const other = writers[1 - i];
    const [read, search] = await Promise.all([
      call(jwt, 'memory_get', { memoryId: own.id }),
      call(jwt, 'memory_search', { query: 'concurrentprivate', mode: 'lexical' }),
      call(jwt, 'memory_get', { memoryId: privateNotes[1 - i].id }, true),
      call(jwt, 'memory_create', { spaceId: other.spaceId, content: 'forbidden' }, true),
    ]);
    assert.equal(read.revision.actor, actor);
    assert.deepEqual(
      search.results.map((item) => item.id),
      [own.id],
    );
  });

  // Either request can win. Check the specific losing response and committed state.
  async function race(name, input, conflict, sameWriter) {
    const results = await together(async (writer, i) => {
      const { jwt } = sameWriter ?? writer;
      const response = await rpc(jwt, 'tools/call', { name, arguments: input(i) });
      assert.equal(response.status, 200);
      return (await response.json()).result;
    });
    const winner = results.findIndex((result) => !result.isError);
    assert.notEqual(winner, -1);
    const loser = results[1 - winner];
    assert.equal(loser.isError, true);
    assert.match(loser.content[0].text, conflict);
    return { winner, saved: results[winner].structuredContent };
  }

  const create = (i) => ({
    spaceId: 'shared',
    idempotencyKey: 'concurrent-create',
    logicalKey: `note-${i}`,
    // Two distinct JSON keys can compare equal under locale collation.
    content: { owner: writers[i].actor, '\u00e9': 1, 'e\u0301': 2 },
    sources: [{ label: 'first' }, { label: 'second' }],
    actorId: 'ignored',
  });
  const { winner, saved } = await race('memory_create', create, /idempotency conflict/i);
  const owner = writers[winner];
  const memoryId = saved.id;
  await call(writers[1 - winner].jwt, 'memory_create', create(winner), true);
  // Two agents can act for the same principal and accidentally reuse a retry key.
  await race(
    'memory_create',
    (i) => ({ spaceId: 'shared', idempotencyKey: 'same-actor', content: i }),
    /idempotency conflict/i,
    owner,
  );
  const retries = await Promise.all(
    Array.from({ length: 4 }, () => call(owner.jwt, 'memory_create', create(winner))),
  );
  assert.ok(retries.every((r) => r.id === memoryId && r.revisionId === saved.revisionId));

  const edit = (i) => ({
    memoryId,
    expectedRevisionId: saved.revisionId,
    mode: 'preserve',
    content: { editor: writers[i].actor },
  });
  const revised = await race('memory_revise', edit, /revision conflict/i);
  const retry = await call(owner.jwt, 'memory_create', {
    ...create(winner),
    content: { 'e\u0301': 2, '\u00e9': 1, owner: owner.actor },
  });
  assert.equal(retry.id, memoryId);
  await call(
    owner.jwt,
    'memory_create',
    { ...create(winner), sources: create(winner).sources.reverse() },
    true,
  );
  const history = await call(owner.jwt, 'memory_history', { memoryId, includeContent: true });
  assert.equal(history.revisions.length, 2);
  const [head, original] = history.revisions;
  assert.equal(head.id, revised.saved.revisionId);
  assert.equal(head.parentRevisionId, saved.revisionId);
  assert.equal(head.actor, writers[revised.winner].actor);
  assert.deepEqual(head.content, edit(revised.winner).content);
  assert.equal(original.actor, owner.actor);
  assert.deepEqual(original.content, create(winner).content);

  await race(
    'memory_create',
    (i) => ({ spaceId: 'shared', logicalKey: 'one-note', content: i }),
    /logical-key-conflict/,
  );
}

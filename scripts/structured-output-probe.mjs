#!/usr/bin/env node
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import * as z from 'zod/v4';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const dataRoot = mkdtempSync(path.join(tmpdir(), 'simple-memory-structured-output-'));
const calledTools = new Set();

function environment() {
  return {
    ...process.env,
    SIMPLE_MEMORY_DATA_DIR: dataRoot,
    SIMPLE_MEMORY_LOG_LEVEL: 'error',
    SIMPLE_MEMORY_MODELS: 'disabled',
  };
}

const client = new Client(
  { name: 'simple-memory-structured-output-probe', version: '3.10.3' },
  { versionNegotiation: { mode: 'auto', probe: { timeoutMs: 5_000 } } },
);
const transport = new StdioClientTransport({
  command: process.execPath,
  args: [path.join(root, 'dist', 'index.js')],
  cwd: root,
  env: environment(),
  stderr: 'pipe',
});

let advertisedTools = new Map();

function resolveLocalReference(root, reference) {
  if (reference === '#') return root;
  if (!reference.startsWith('#/')) return undefined;
  let value = root;
  for (const encodedPart of reference.slice(2).split('/')) {
    if (typeof value !== 'object' || value === null) return undefined;
    const part = encodedPart.replaceAll('~1', '/').replaceAll('~0', '~');
    value = value[part];
  }
  return value;
}

function containsRecursiveReference(schema) {
  const active = new Set();
  const visit = (value) => {
    if (typeof value !== 'object' || value === null) return false;
    if (active.has(value)) return true;
    active.add(value);

    if (!Array.isArray(value) && typeof value.$ref === 'string') {
      const target = resolveLocalReference(schema, value.$ref);
      if (target !== undefined && visit(target)) return true;
    }

    for (const [key, child] of Object.entries(value)) {
      if (key !== '$ref' && visit(child)) return true;
    }
    active.delete(value);
    return false;
  };
  return visit(schema);
}

async function call(name, arguments_) {
  const response = await client.callTool({ name, arguments: arguments_ });
  assert.equal(response.isError, undefined, `${name} must succeed`);
  assert.notEqual(response.structuredContent, undefined, `${name} must return structuredContent`);

  const text = response.content.find((item) => item.type === 'text');
  assert(text, `${name} must retain a JSON text block`);
  const parsedText = JSON.parse(text.text);
  assert.equal(text.text, JSON.stringify(parsedText), `${name} JSON text must remain minified`);
  assert.deepEqual(
    response.structuredContent,
    parsedText,
    `${name} structuredContent must equal its JSON text representation`,
  );

  const tool = advertisedTools.get(name);
  assert(tool?.outputSchema, `${name} must advertise outputSchema`);
  const validator = z.fromJSONSchema(tool.outputSchema);
  const validation = validator.safeParse(response.structuredContent);
  assert(
    validation.success,
    `${name} structuredContent must validate: ${validation.error?.message ?? 'unknown error'}`,
  );
  calledTools.add(name);
  return parsedText;
}

async function probeRevisionModes(spaceId) {
  const date = '2026-01-01T00:00:00.000Z';
  const fields = {
    title: 'Parcel',
    kind: 'log',
    tags: ['dock'],
    metadata: { flag: false },
    sources: [{ uri: 'urn:log', observedAt: date }],
    confidence: 0,
    salience: 0,
    observedAt: date,
    validFrom: date,
    validTo: '2028-01-01T00:00:00.000Z',
    reviewAfter: '2029-01-01T00:00:00.000Z',
    expiresAt: '2030-01-01T00:00:00.000Z',
  };
  const created = await call('memory_create', { spaceId, ...fields, content: { old: true } });
  const memoryId = created.id;
  const read = async () => (await call('memory_get', { memoryId })).revision;
  const first = await read();
  assert.equal(first.sources[0].observedAt, undefined);
  const base = { memoryId, expectedRevisionId: first.id, content: { next: false } };
  async function rejected(args, pattern) {
    const response = await client.callTool({ name: 'memory_revise', arguments: args });
    assert.equal(response.isError, true);
    assert.match(response.content[0].text, pattern);
    return response.content[0].text;
  }
  assert.match(
    advertisedTools.get('memory_revise').inputSchema.properties.expectedRevisionId.description,
    /revision[.]id/,
  );
  await rejected(
    { memoryId, content: 'missing' },
    /revision[.]id.*memory_get.*revisionId.*memory_search/,
  );
  await rejected({ ...base, mode: 'typo' }, /mode/);
  const reason = await rejected(base, /preserve.*replace/);
  for (const key of Object.keys(fields)) assert.ok(reason.includes(key), key);
  await rejected({ ...base, mode: 'preserve', validTo: date }, /validFrom/);
  assert.deepEqual(await read(), first);
  const db = new DatabaseSync(path.join(dataRoot, 'memory.db'), { readOnly: true });
  try {
    assert.equal(
      db.prepare('SELECT count(*) AS n FROM memory_revisions WHERE memory_id = ?').get(memoryId).n,
      1,
    );
    assert.equal(
      db
        .prepare(
          'SELECT count(*) AS n FROM index_jobs JOIN memory_revisions ON revision_id = memory_revisions.id WHERE memory_id = ? AND revision_number > 1',
        )
        .get(memoryId).n,
      0,
    );
  } finally {
    db.close();
  }
  // Changing observedAt exposes the original source timestamp hidden by compact reads.
  const observedAt = '2026-02-01T00:00:00.000Z';
  const next = await call('memory_revise', { ...base, mode: 'preserve', observedAt });
  const kept = await read();
  for (const [key, value] of Object.entries({ ...fields, observedAt, content: base.content }))
    assert.deepEqual(kept[key], value, key);
  await rejected(base, /Revision conflict/);
  const third = await call('memory_revise', {
    ...base,
    expectedRevisionId: next.revisionId,
    mode: 'preserve',
    metadata: { new: true },
    sources: [],
    tags: [],
  });
  const changed = await read();
  assert.deepEqual(changed.metadata, { new: true });
  assert.equal(changed.sources, undefined);
  assert.equal(changed.tags, undefined);
  await call('memory_revise', { ...base, expectedRevisionId: third.revisionId, mode: 'replace' });
  const cleared = await read();
  for (const key of Object.keys(fields)) assert.equal(cleared[key], undefined, key);
  await call('memory_revise', { ...base, expectedRevisionId: cleared.id, content: false });
  assert.equal((await read()).content, false);
}

try {
  await client.connect(transport);
  const listed = await client.listTools(undefined, { cacheMode: 'refresh' });
  advertisedTools = new Map(listed.tools.map((tool) => [tool.name, tool]));
  assert.equal(advertisedTools.size, 22, 'all Simple Memory tools must be advertised');
  for (const tool of advertisedTools.values()) {
    assert(tool.outputSchema, `${tool.name} must advertise outputSchema`);
    assert.equal(
      containsRecursiveReference(tool.inputSchema),
      false,
      `${tool.name} inputSchema must not contain recursive references`,
    );
    assert.equal(
      containsRecursiveReference(tool.outputSchema),
      false,
      `${tool.name} outputSchema must not contain recursive references`,
    );
    z.fromJSONSchema(tool.outputSchema);
  }

  await call('memory_status', { probeModels: false });
  const detailedStatus = await call('memory_status', {
    probeModels: false,
    includeDetails: true,
  });
  assert.equal(typeof detailedStatus.database, 'string', 'detailed status must retain database');
  assert.equal(
    detailedStatus.inferenceScheduler?.queueLimit,
    128,
    'detailed status must expose bounded inference scheduler diagnostics',
  );

  const space = await call('space_create', {
    name: 'Structured output probe',
    description: 'Exercises every MCP tool output contract.',
    metadata: { fixture: true },
  });
  const spaces = await call('space_list', {
    id: space.id,
    includeMetadata: true,
  });
  assert.deepEqual(spaces.items[0]?.metadata, { fixture: true }, 'space metadata opt-in');

  const canonical = await call('memory_create', {
    spaceId: space.id,
    logicalKey: 'structured/canonical',
    title: 'Structured canonical memory',
    kind: 'protocol-probe',
    content: { marker: 'STRUCTURED-OUTPUT-PROBE', version: 1 },
    tags: ['structured-output'],
    metadata: { owner: 'probe' },
    sources: [
      {
        uri: 'urn:simple-memory:structured-output',
        type: 'fixture',
        metadata: { phase: 1 },
      },
    ],
    confidence: 0.95,
    salience: 0.8,
  });
  const duplicate = await call('memory_create', {
    spaceId: space.id,
    logicalKey: 'structured/duplicate',
    title: 'Structured duplicate memory',
    kind: 'protocol-probe',
    content: { marker: 'STRUCTURED-OUTPUT-DUPLICATE' },
  });

  const revised = await call('memory_revise', {
    memoryId: canonical.id,
    expectedRevisionId: canonical.revisionId,
    spaceId: space.id,
    title: 'Structured canonical memory',
    kind: 'protocol-probe',
    content: {
      marker: 'STRUCTURED-OUTPUT-PROBE',
      version: 2,
      nested: { levels: [{ values: [null, true, 17, 'deep-json'] }] },
    },
    tags: ['structured-output'],
    metadata: { owner: 'probe', nested: { retained: ['yes'] } },
    sources: [
      {
        uri: 'urn:simple-memory:structured-output',
        type: 'fixture',
        metadata: { phase: 2 },
      },
    ],
    confidence: 0.96,
    salience: 0.85,
    observedAt: '2026-01-08T12:00:00.000Z',
  });

  const memory = await call('memory_get', { memoryId: canonical.id });
  assert.deepEqual(memory.revision.content, {
    marker: 'STRUCTURED-OUTPUT-PROBE',
    version: 2,
    nested: { levels: [{ values: [null, true, 17, 'deep-json'] }] },
  });
  assert.deepEqual(
    memory.revision.metadata,
    { owner: 'probe', nested: { retained: ['yes'] } },
    'arbitrarily nested metadata must remain lossless',
  );
  const historicalEvidence = await call('memory_read_evidence', {
    memoryId: canonical.id,
    revisionId: canonical.revisionId,
    path: 'sources/0/metadata/phase',
  });
  assert.equal(historicalEvidence.text, '1');
  assert.equal(historicalEvidence.revisionId, canonical.revisionId);

  const evidenceText = `${'a'.repeat(127)}🧭${'b'.repeat(200)}\nField: Approval (current)\n${'c'.repeat(200)}`;
  const evidenceRecord = await call('memory_create', {
    spaceId: space.id,
    content: { 'field/name~': evidenceText },
  });
  const evidenceRequest = { memoryId: evidenceRecord.id, path: '$/field~1name~0', maxChars: 128 };
  const firstEvidence = await call('memory_read_evidence', evidenceRequest);
  assert.equal(firstEvidence.end, 127, 'a page must not cut a surrogate pair');
  const nextEvidence = await call('memory_read_evidence', {
    ...evidenceRequest,
    offset: firstEvidence.end,
  });
  assert(nextEvidence.text.startsWith('🧭'), 'resuming must retain the whole character');
  const anchoredEvidence = await call('memory_read_evidence', {
    ...evidenceRequest,
    anchor: 'approval (current)',
  });
  assert.equal(anchoredEvidence.anchorMatched, true);
  assert(anchoredEvidence.text.includes('Field: Approval (current)'));
  assert.equal(
    anchoredEvidence.text,
    evidenceText.slice(anchoredEvidence.start, anchoredEvidence.end),
  );
  assert.equal(anchoredEvidence.totalChars, evidenceText.length);
  await call('memory_create', {
    spaceId: space.id,
    content: 'Approval failed before the current approval rule was changed to automatic.',
  });
  const phraseSearch = await call('memory_search', {
    query: 'Approval (current)',
    spaceIds: [space.id],
    mode: 'phrase',
    explain: true,
  });
  assert.equal(phraseSearch.mode, 'phrase');
  assert.deepEqual(
    phraseSearch.results.map(({ id }) => id),
    [evidenceRecord.id],
  );
  assert.match(phraseSearch.results[0].excerpt, /Approval \(current\)/u);
  const transcript = await call('memory_create', {
    spaceId: space.id,
    content: `${'Navigation control\n'.repeat(280)}Batch handoff approved\nReturn to dashboard`,
  });
  const phraseFromOriginal = await call('memory_search', {
    query: 'Batch handoff approved',
    spaceIds: [space.id],
    mode: 'phrase',
    includeEvidence: true,
  });
  assert.equal(phraseFromOriginal.results[0]?.id, transcript.id);
  assert.equal(phraseFromOriginal.results[0]?.segmentPath, '$');
  assert.match(
    phraseFromOriginal.results[0].excerpt,
    /Batch handoff approved\nReturn to dashboard/u,
  );
  const deepField = `${'Routine inspection records. '.repeat(185)}\n\n${'Switch the transfer route before signoff. '.repeat(55)}\nDeep record dispatch code NQ-704.`;
  const deepRecord = await call('memory_create', {
    spaceId: space.id,
    content: { guide: deepField },
  });
  const passageSearch = await call('memory_search', {
    query: 'transfer route signoff',
    spaceIds: [space.id],
    mode: 'lexical',
    topK: 5,
    includeMatch: true,
  });
  const matched = passageSearch.results.find((hit) => hit.id === deepRecord.id);
  assert(matched?.passageRef, 'an indexed match must expose a passage reference on request');
  assert(
    !matched.excerpt.includes('NQ-704'),
    'the default excerpt must leave the fixture code beyond its boundary',
  );
  const opened = await call('memory_read_evidence', {
    memoryId: matched.id,
    revisionId: matched.revisionId,
    passageRef: matched.passageRef,
  });
  assert.equal(opened.source, 'original');
  assert(opened.text.includes('NQ-704'));
  assert.equal(opened.text, deepField.slice(opened.start, opened.end));
  const badRef = await client.callTool({
    name: 'memory_read_evidence',
    arguments: {
      memoryId: matched.id,
      revisionId: matched.revisionId,
      passageRef: `${matched.passageRef.split(':')[0]}:${'0'.repeat(64)}`,
    },
  });
  assert.equal(badRef.isError, true, 'a stale or modified reference must fail');

  const disjointField = `Signal ALFA-291.\n${'Unpunctuated detail\n'.repeat(250)}Signal BETA-932.`;
  const disjointRecord = await call('memory_create', { spaceId: space.id, content: disjointField });
  const disjointSearch = await call('memory_search', {
    query: 'ALFA-291 BETA-932',
    spaceIds: [space.id],
    mode: 'lexical',
    topK: 5,
    includeMatch: true,
  });
  const disjointMatch = disjointSearch.results.find((hit) => hit.id === disjointRecord.id);
  assert(disjointMatch?.passageRef);
  const disjointRead = await call('memory_read_evidence', {
    memoryId: disjointMatch.id,
    revisionId: disjointMatch.revisionId,
    passageRef: disjointMatch.passageRef,
  });
  assert.equal(disjointRead.source, 'indexed');
  assert.equal(disjointRead.text, 'Signal ALFA-291. Signal BETA-932.');
  const phraseFixture = await call('memory_create', {
    spaceId: space.id,
    content: 'Result: Kilo ſample — XQZ98438.',
  });
  const findPhrase = (query, states) =>
    call('memory_search', {
      query,
      spaceIds: [space.id],
      mode: 'phrase',
      ...(states ? { states } : {}),
    });
  assert.equal((await findPhrase('kilo sample')).results[0]?.id, phraseFixture.id);
  assert.equal((await findPhrase('xqz98438')).results[0]?.id, phraseFixture.id);
  const changedPhrase = await call('memory_revise', {
    memoryId: phraseFixture.id,
    expectedRevisionId: phraseFixture.revisionId,
    content: 'The current value is JVD73156.',
  });
  assert.deepEqual((await findPhrase('xqz98438')).results, []);
  assert.equal((await findPhrase('jvd73156')).results[0]?.revisionId, changedPhrase.revisionId);
  await call('memory_archive', { memoryId: phraseFixture.id });
  assert.deepEqual((await findPhrase('jvd73156')).results, []);
  assert.equal((await findPhrase('jvd73156', ['archived'])).results[0]?.id, phraseFixture.id);
  await call('memory_delete', { memoryId: phraseFixture.id });
  const phraseDatabase = new DatabaseSync(path.join(dataRoot, 'memory.db'), { readOnly: true });
  try {
    assert.equal(
      phraseDatabase
        .prepare(
          "SELECT count(*) AS count FROM memory_phrase_fts WHERE memory_phrase_fts MATCH 'xqz OR jvd'",
        )
        .get().count,
      0,
    );
    assert.equal(
      phraseDatabase
        .prepare(
          'SELECT count(*) AS count FROM memory_phrase_documents WHERE revision_id IN (?, ?)',
        )
        .get(phraseFixture.revisionId, changedPhrase.revisionId).count,
      0,
    );
  } finally {
    phraseDatabase.close();
  }
  const historySummary = await call('memory_history', {
    memoryId: canonical.id,
    limit: 1,
  });
  assert.equal(historySummary.revisions[0]?.content, undefined, 'history content defaults off');
  const historyDetail = await call('memory_history', {
    memoryId: canonical.id,
    includeContent: true,
  });
  assert.equal(historyDetail.revisions.length, 2, 'history content opt-in');

  await call('memory_list', { spaceId: space.id, limit: 1 });
  const compactSearch = await call('memory_search', {
    query: 'STRUCTURED-OUTPUT-PROBE',
    spaceIds: [space.id],
    mode: 'lexical',
    topK: 2,
  });
  assert.equal(compactSearch.mode, undefined, 'ordinary search must omit diagnostics');
  assert.equal(compactSearch.timingMs, undefined, 'ordinary search must omit timing');
  assert.equal(compactSearch.stageTimings, undefined, 'ordinary search must omit stage timings');
  const searchWithEvidence = await call('memory_search', {
    query: 'STRUCTURED-OUTPUT-PROBE',
    spaceIds: [space.id],
    mode: 'lexical',
    topK: 2,
    includeEvidence: true,
  });
  assert(searchWithEvidence.results[0]?.segmentPath);
  assert.deepEqual(
    {
      ...searchWithEvidence,
      results: searchWithEvidence.results.map(({ segmentPath, ...item }) => item),
    },
    compactSearch,
    'evidence opt-in must only add the field pointer',
  );
  assert.equal(
    compactSearch.results[0]?.score,
    undefined,
    'ordinary search score must remain hidden',
  );
  assert.equal(
    compactSearch.results[0]?.sources?.[0]?.metadata,
    undefined,
    'ordinary search source metadata must remain hidden',
  );
  const explainedSearch = await call('memory_search', {
    query: 'STRUCTURED-OUTPUT-PROBE',
    spaceIds: [space.id],
    mode: 'lexical',
    topK: 2,
    explain: true,
    includeSourceMetadata: true,
  });
  const temporalSearch = await call('memory_search', {
    query: 'STRUCTURED-OUTPUT-PROBE',
    spaceIds: [space.id],
    mode: 'lexical',
    timeWindows: [{ start: '2026-01-08T00:00:00.000Z', end: '2026-01-09T00:00:00.000Z' }],
  });
  assert.equal(temporalSearch.temporal?.source, 'explicit', 'temporal plan must be visible');
  assert.equal(
    temporalSearch.results[0]?.timeMatch?.basis,
    'observed',
    'observation basis must be visible without explain',
  );
  assert.equal(
    temporalSearch.results[0]?.score,
    undefined,
    'temporal search still hides scores by default',
  );
  assert.equal(explainedSearch.mode, 'lexical', 'explained search mode');
  assert.equal(typeof explainedSearch.timingMs, 'number', 'explained search timing');
  assert.equal(typeof explainedSearch.results[0]?.score?.fusedScore, 'number', 'explained score');
  assert(
    explainedSearch.stageTimings && typeof explainedSearch.stageTimings.exactMs === 'number',
    'explained search must expose stage timings',
  );
  assert.deepEqual(
    explainedSearch.results[0]?.sources?.[0]?.metadata,
    { phase: 2 },
    'search source metadata opt-in',
  );

  await call('memory_feedback', {
    memoryId: canonical.id,
    revisionId: revised.revisionId,
    scope: 'content',
    signal: 'verified',
    actorType: 'agent',
    note: 'Structured output fixture verification.',
    metadata: { fixture: true },
  });
  const feedback = await call('memory_feedback_list', {
    memoryId: canonical.id,
    includeDetails: true,
  });
  assert.equal(feedback.items[0]?.note, 'Structured output fixture verification.');

  const link = await call('memory_link', {
    fromMemoryId: canonical.id,
    toMemoryId: duplicate.id,
    relation: 'duplicates',
    metadata: { fixture: true },
  });
  const traversal = await call('memory_traverse', {
    memoryId: canonical.id,
    maxDepth: 1,
    explain: true,
  });
  assert.equal(traversal.items.length, 2, 'traversal must include root and linked memory');
  await call('memory_unlink', { linkId: link.id });

  await call('memory_archive', { memoryId: duplicate.id });
  await call('memory_restore', { memoryId: duplicate.id });
  await call('memory_merge', {
    canonicalMemoryId: canonical.id,
    expectedCanonicalRevisionId: revised.revisionId,
    duplicates: [
      {
        memoryId: duplicate.id,
        expectedRevisionId: duplicate.revisionId,
      },
    ],
    reason: 'Structured output fixture duplicate.',
  });
  const redirected = await call('memory_get_by_key', {
    spaceId: space.id,
    logicalKey: 'structured/duplicate',
  });
  assert.equal(redirected.redirectedFromMemoryId, duplicate.id, 'logical-key redirect output');

  // The ordinary result is project state. The agent can discover and read
  // both missing rules without rephrasing the query or expanding the result set.
  const pref = { spaceId: space.id, kind: 'user-preference' };
  const lookup = (preferenceTopics, extra = {}) =>
    call('memory_list', { spaceId: space.id, preferenceTopics, ...extra });
  const recall = (extra = {}) =>
    call('memory_search', {
      query: 'fixturedeployment',
      spaceIds: [space.id],
      mode: 'lexical',
      topK: 1,
      ...extra,
    });
  await call('memory_create', { spaceId: space.id, kind: 'state', content: 'fixturedeployment' });
  const baseline = await recall();
  assert.equal(baseline.results.length, 1);
  const titleRule = {
    rule: 'Include the service name.',
    appliesTo: ['PR title', 'review subject'],
    scope: 'Atlas',
  };
  const bodyRule = {
    rule: 'Include check results.',
    appliesTo: ['PR body'],
    exceptions: 'Skip draft reviews.',
  };
  const subject = await call('memory_create', { ...pref, content: titleRule });
  const body = await call('memory_create', {
    ...pref,
    content: { ...bodyRule, evidence: 'Source note' },
  });
  for (const content of [
    'Legacy rule',
    { rule: ' ', appliesTo: ['x'] },
    { rule: 123, appliesTo: ['x'] },
    { rule: 'x', appliesTo: 'x' },
    { rule: 'Missing labels' },
    ...[
      [],
      [''],
      ['a', 'b', 'c', 'd'],
      ['a', 'a'],
      ['a\nb'],
      ['x'.repeat(57)],
      [' padded '],
      ['a\u2028b'],
      ['\u0000'],
      [1],
    ].map((appliesTo) => ({ rule: 'Invalid', appliesTo })),
  ]) {
    const rejected = await client.callTool({
      name: 'memory_create',
      arguments: { ...pref, content },
    });
    assert.equal(rejected.isError, true);
    assert.match(rejected.content[0].text, /appliesTo/);
  }
  const rejected = await client.callTool({
    name: 'memory_revise',
    arguments: {
      memoryId: subject.id,
      expectedRevisionId: subject.revisionId,
      mode: 'preserve',
      content: { rule: 'Change' },
    },
  });
  assert.equal(rejected.isError, true);
  assert.match(rejected.content[0].text, /review subject/);
  assert.equal(
    (await call('memory_get', { memoryId: subject.id })).revision.id,
    subject.revisionId,
  );
  const alias = await recall({ query: 'review subject' });
  assert.equal(alias.results[0].id, subject.id);
  assert.deepEqual(JSON.parse(alias.results[0].excerpt), {
    rule: titleRule.rule,
    scope: titleRule.scope,
  });
  const evidence = await recall({ query: 'review subject', includeEvidence: true });
  assert.match(evidence.results[0].excerpt, /review subject/);
  const match = await recall({ query: 'PR body' });
  assert.equal(
    JSON.parse(match.results.find((x) => x.id === body.id).excerpt).exceptions,
    bodyRule.exceptions,
  );
  const extraSpace = await call('space_create', { name: 'Preference boundaries' });
  const extra = { ...pref, spaceId: extraSpace.id };
  const oversized = await call('memory_create', {
    ...extra,
    content: {
      rule: 'Do not return this without all conditions.',
      exceptions: 'x'.repeat(2400),
      appliesTo: ['oversizedalias', 'x'.repeat(56)],
    },
  });
  const longHit = await recall({ query: 'oversizedalias', spaceIds: [extra.spaceId] });
  assert.equal(longHit.results[0].id, oversized.id);
  assert.match(longHit.results[0].excerpt, /memory_get/);
  assert.doesNotMatch(longHit.results[0].excerpt, /Do not return/);
  const old = await call('memory_create', {
    ...extra,
    content: { rule: 'First', appliesTo: ['primaryone', 'secondaryneedle'] },
  });
  await call('memory_create', {
    spaceId: extra.spaceId,
    title: 'secondaryneedle details',
    content: 'secondaryneedle secondaryneedle secondaryneedle',
  });
  const hints = await recall({ spaceIds: [extra.spaceId], query: 'secondaryneedle' });
  assert.equal(hints.preferenceTopics[0], 'secondaryneedle');
  assert.equal((await lookup(['secondaryneedle'], { spaceId: extra.spaceId })).items[0].id, old.id);
  const changed = await call('memory_revise', {
    memoryId: old.id,
    expectedRevisionId: old.revisionId,
    mode: 'preserve',
    content: { rule: 'Second', appliesTo: ['replacementonly'] },
  });
  assert.equal((await lookup(['secondaryneedle'], { spaceId: extra.spaceId })).items.length, 0);
  assert.equal(
    (await lookup(['replacementonly'], { spaceId: extra.spaceId })).items[0].revisionId,
    changed.revisionId,
  );
  assert.deepEqual(
    (await call('memory_get', { memoryId: old.id, revisionId: old.revisionId })).revision.content
      .appliesTo,
    ['primaryone', 'secondaryneedle'],
  );
  const conflict = await client.callTool({
    name: 'memory_revise',
    arguments: {
      memoryId: old.id,
      expectedRevisionId: old.revisionId,
      mode: 'preserve',
      content: { rule: 'Stale' },
    },
  });
  assert.match(conflict.content[0].text, /Revision conflict/);
  const outside = await call('memory_create', {
    ...pref,
    spaceId: 'default',
    content: { ...titleRule, rule: 'Global only' },
  });
  for (const dates of [
    { expiresAt: '2000-01-01T00:00:00Z' },
    { validTo: '2000-01-01T00:00:00Z' },
    { reviewAfter: '2000-01-01T00:00:00Z' },
    { validFrom: '2099-01-01T00:00:00Z' },
  ])
    await call('memory_create', {
      ...pref,
      ...dates,
      content: { rule: 'Unavailable', appliesTo: ['hidden topic'] },
    });
  assert.equal((await lookup(['hidden topic'])).items.length, 0);
  const resultWithTopics = await recall();
  assert.deepEqual(resultWithTopics.results, baseline.results);
  assert.equal(resultWithTopics.preferenceCount, 2);
  assert.deepEqual(resultWithTopics.preferenceTopics.sort(), ['PR body', 'PR title']);
  const both = await lookup([...resultWithTopics.preferenceTopics, 'review subject']);
  assert.equal(both.items.length, 2);
  assert.deepEqual(both.items.find((x) => x.id === subject.id).preference, titleRule);
  assert.deepEqual(both.items.find((x) => x.id === body.id).preference, bodyRule);
  const firstPage = await lookup(resultWithTopics.preferenceTopics, { limit: 1 });
  const lastPage = await lookup(resultWithTopics.preferenceTopics, {
    limit: 1,
    cursor: firstPage.nextCursor,
  });
  assert.notEqual(firstPage.items[0].id, lastPage.items[0].id);
  assert.equal(lastPage.nextCursor, undefined);
  assert.deepEqual(
    (await lookup(['review subject'], { spaceId: 'default' })).items.map((x) => x.id),
    [outside.id],
  );
  assert.equal((await lookup(['PR'])).items.length, 0);
  assert.equal(
    (await client.callTool({ name: 'memory_list', arguments: { preferenceTopics: ['PR body'] } }))
      .isError,
    true,
  );
  const globalRecall = await recall({ spaceIds: ['default'], kinds: ['user-preference'] });
  assert.equal(globalRecall.preferenceCount, 1);
  assert.equal(globalRecall.preferenceTopics, undefined);
  assert.equal(
    (await recall({ spaceIds: ['default'], kinds: ['user-preference'], query: 'Global only' }))
      .preferenceCount,
    undefined,
  );
  const direct = await recall({ query: 'service name' });
  assert.equal(direct.results[0].id, subject.id);
  assert.deepEqual(direct.preferenceTopics, ['PR body']);
  const reminder = {
    memoryId: subject.id,
    revisionId: subject.revisionId,
    scope: 'content',
    actorType: 'user',
    signal: 'correct',
    metadata: { reiterated: true },
  };
  const readRule = async () => (await lookup(['review subject'])).items[0];
  for (const other of [
    { metadata: {} },
    { metadata: { reiterated: 1 } },
    { actorType: 'agent' },
    { signal: 'verified' },
    { scope: 'retrieval', signal: 'relevant', query: 'service name' },
  ])
    await call('memory_feedback', { ...reminder, ...other });
  assert.equal((await readRule()).reiterationCount, undefined);
  for (const idempotencyKey of ['first', 'first', 'second']) {
    await call('memory_feedback', { ...reminder, idempotencyKey });
  }
  assert.equal((await readRule()).reiterationCount, 2);
  const after = await recall({ query: 'service name' });
  assert.equal(after.results[0].id, subject.id);
  assert.equal(after.results[0].reiterationCount, 2);
  assert.deepEqual(after.preferenceTopics, direct.preferenceTopics);
  const detail = await call('memory_get', { memoryId: subject.id });
  assert.equal(detail.feedbackSummary.reiterationCount, 2);
  assert.equal(detail.revision.id, subject.revisionId);
  await call('memory_feedback', {
    ...reminder,
    memoryId: outside.id,
    revisionId: outside.revisionId,
  });
  assert.equal(
    (await recall({ spaceIds: ['default'], kinds: ['user-preference'], query: 'Global only' }))
      .results[0].reiterationCount,
    1,
  );
  const redundant = await call('memory_create', {
    ...pref,
    content: titleRule,
    logicalKey: 'fixture/redundant-title',
  });
  await call('memory_feedback', {
    ...reminder,
    memoryId: redundant.id,
    revisionId: redundant.revisionId,
  });
  await call('memory_merge', {
    canonicalMemoryId: subject.id,
    expectedCanonicalRevisionId: subject.revisionId,
    duplicates: [{ memoryId: redundant.id, expectedRevisionId: redundant.revisionId }],
    reason: 'Identical rule, scope and exceptions.',
  });
  const mergedRules = await lookup(['review subject']);
  assert.equal(mergedRules.items.length, 1);
  assert.equal(mergedRules.items[0].reiterationCount, 2);
  assert.equal((await call('memory_feedback_list', { memoryId: redundant.id })).items.length, 1);
  for (const filter of [
    { mode: 'phrase' },
    { atTime: new Date().toISOString() },
    { spaceIds: [] },
    { explain: true },
    { kinds: ['state'] },
    { spaceIds: ['default', space.id] },
  ]) {
    const filtered = await recall(filter);
    assert.equal(filtered.preferenceCount, undefined);
    assert.equal(filtered.preferenceTopics, undefined);
  }
  await call('memory_archive', { memoryId: body.id });
  assert.equal((await lookup(['PR body'])).items.length, 0);
  assert.deepEqual((await recall()).preferenceTopics, ['PR title']);
  await call('memory_revise', {
    mode: 'preserve',
    memoryId: subject.id,
    expectedRevisionId: subject.revisionId,
    content: { ...titleRule, appliesTo: ['release title'] },
  });
  assert.equal((await lookup(['PR title'])).items.length, 0);
  const revisedPreference = (await lookup(['release title'])).items[0];
  assert.equal(revisedPreference.reiterationCount, undefined);
  await call('memory_feedback', {
    memoryId: subject.id,
    revisionId: revisedPreference.revisionId,
    scope: 'content',
    signal: 'stale',
    actorType: 'user',
  });
  assert.equal((await lookup(['release title'])).items.length, 0);
  assert.equal((await recall()).preferenceTopics, undefined);
  for (let n = 0; n < 6; n++)
    await call('memory_create', {
      ...pref,
      content: { rule: 'Check the task', appliesTo: [`topic ${n}`] },
    });
  const bounded = await recall();
  assert.equal(bounded.preferenceTopics.length, 4);
  assert.equal(bounded.preferenceCount, 6);
  assert.equal((await lookup(bounded.preferenceTopics)).items.length, 4);
  // An older rule below the primary cutoff must compete before the topic
  // limit is applied, even when newer preferences dominate the space.
  const oldRule = await call('memory_create', {
    ...pref,
    content: {
      rule: 'Record rollback readiness for catalogrollout.',
      appliesTo: ['launch reviews'],
    },
  });
  for (let n = 0; n < 34; n++) {
    await call('memory_create', {
      ...pref,
      content: { rule: 'Use plain language.', appliesTo: [`newsletter ${n}`] },
    });
  }
  const projectFact = await call('memory_create', {
    spaceId: space.id,
    kind: 'state',
    title: 'Latest catalogrollout readiness checks',
    content: 'catalogrollout readiness catalogrollout readiness',
  });
  const ranked = await recall({ query: 'catalogrollout readiness' });
  assert.equal(ranked.results[0].id, projectFact.id);
  assert.equal(ranked.preferenceTopics[0], 'launch reviews');
  assert.equal((await lookup([ranked.preferenceTopics[0]])).items[0].id, oldRule.id);
  assert(!(await recall()).preferenceTopics.includes('launch reviews'));
  await call('memory_delete', { memoryId: outside.id });

  await probeRevisionModes(space.id);
  await call('space_delete', { spaceId: space.id });
  await call('space_restore', { spaceId: space.id });
  await call('memory_delete', { memoryId: duplicate.id });
  await call('memory_delete', { memoryId: canonical.id });

  assert.deepEqual(
    [...calledTools].sort(),
    [...advertisedTools.keys()].sort(),
    'every advertised tool must produce a validated structured response',
  );
  console.log(
    JSON.stringify({
      status: 'ok',
      toolsAdvertised: advertisedTools.size,
      toolsCalled: calledTools.size,
      structuredParity: true,
      outputSchemaValidation: true,
      recursiveSchemas: false,
    }),
  );
} finally {
  await client.close().catch(() => undefined);
  await rm(dataRoot, { recursive: true, force: true, maxRetries: 5, retryDelay: 250 });
}

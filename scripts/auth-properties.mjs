import assert from 'node:assert/strict';
import * as fc from 'fast-check';
import {
  AuthorizationService,
  expandMemoryScopes,
  globalLevelFromScopes,
} from '../dist/access/authorization.js';
import { claimGrants } from '../dist/access/grants.js';
import { workerEnvironment } from '../dist/models/worker-environment.js';

export function checkAuthProperties() {
  assert.deepEqual(
    workerEnvironment({
      PATH: 'bin',
      SIMPLE_MEMORY_OAUTH_GRANTS_TOKEN: 'secret',
      simple_memory_oauth_client_secret: 'secret',
    }),
    { PATH: 'bin' },
  );
  const levels = ['read', 'write', 'manage'];
  const level = fc.constantFrom(...levels);
  const optional = fc.option(level, { nil: undefined });
  const service = new AuthorizationService({ mode: 'oauth' });
  const space = fc.oneof(
    fc.constantFrom('constructor', 'toString', 'alpha'),
    fc.string({ minLength: 1 }).filter((s) => s !== '*'),
  );
  fc.assert(
    fc.property(
      space,
      level,
      optional,
      optional,
      level,
      (id, scope, direct, wildcard, required) => {
        const grants = {
          ...(wildcard ? { '*': wildcard } : {}),
          ...(direct ? { [id]: direct } : {}),
        };
        const scopes = expandMemoryScopes([`memory:${scope}`]);
        const context = {
          mode: 'oauth',
          principal: 'alice',
          globalLevel: globalLevelFromScopes(scopes),
          grants,
        };
        const allowed =
          levels.indexOf(required) <=
          Math.min(levels.indexOf(scope), levels.indexOf(direct ?? wildcard));
        assert.equal(service.can(context, id, required), allowed);
        assert.equal(service.actor(context, 'forged'), 'alice');
        assert.equal(
          scopes.includes(`memory:${required}`),
          levels.indexOf(scope) >= levels.indexOf(required),
        );
        assert.equal(service.can({ ...context, grants: {} }, id, 'read'), false);
      },
    ),
    { numRuns: 500 },
  );
  fc.assert(
    fc.property(level, level, (one, two) => {
      const source = {
        kind: 'mapping',
        claim: 'groups',
        mapping: { first: { shared: one }, second: { shared: two } },
      };
      const expected = levels[Math.max(levels.indexOf(one), levels.indexOf(two))];
      for (const groups of [
        ['first', 'second'],
        ['second', 'first', 'first', 'unknown'],
      ]) {
        assert.equal(claimGrants(source, 'unused', { groups }).shared, expected);
      }
      assert.deepEqual(Object.keys(claimGrants(source, 'unused', { groups: ['unknown'] })), []);
    }),
  );
}

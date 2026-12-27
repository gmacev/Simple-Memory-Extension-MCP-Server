import * as z from 'zod/v4';
import { parseAccessClaim, type SpaceAccessLevel, spaceAccessLevels } from './authorization.js';

const mappingSchema = z.strictObject({
  claim: z.string().trim().min(1),
  mapping: z.record(
    z.string().min(1),
    z.record(z.string().min(1).max(200), z.enum(spaceAccessLevels)),
  ),
});
export const parseGrantMapping = (input: unknown) => mappingSchema.parse(input);

export interface OAuthOptions {
  verifier: { kind: 'jwt' } | { kind: 'introspection'; clientId: string; clientSecret: string };
  grants:
    | { kind: 'claim' }
    | ({ kind: 'mapping' } & z.infer<typeof mappingSchema>)
    | { kind: 'external'; url: URL; token: string };
}

export function claimGrants(
  source: OAuthOptions['grants'],
  claimName: string,
  claims: Record<string, unknown>,
) {
  if (source.kind === 'external') return {};
  if (source.kind === 'claim') return parseAccessClaim(claims[claimName]);
  const raw = claims[source.claim];
  const names =
    typeof raw === 'string' ? [raw] : z.array(z.string()).parse(raw === undefined ? [] : raw);
  const result: Record<string, SpaceAccessLevel> = Object.create(null);
  for (const name of names) {
    if (!Object.hasOwn(source.mapping, name)) continue;
    for (const [space, level] of Object.entries(source.mapping[name] ?? {})) {
      const previous = result[space];
      if (!previous || spaceAccessLevels.indexOf(level) > spaceAccessLevels.indexOf(previous))
        result[space] = level;
    }
  }
  return result;
}

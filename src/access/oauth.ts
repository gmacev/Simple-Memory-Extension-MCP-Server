import { discoverAuthorizationServerMetadata } from '@modelcontextprotocol/client';
import {
  type AuthInfo,
  OAuthError,
  OAuthErrorCode,
  type OAuthTokenVerifier,
} from '@modelcontextprotocol/server';
import { createRemoteJWKSet, customFetch, errors, type JWTPayload, jwtVerify } from 'jose';
import { secureServiceUrl } from '../config.js';
import {
  type AccessConfiguration,
  expandMemoryScopes,
  globalLevelFromScopes,
  oauthAuthExtra,
  parseAccessClaim,
} from './authorization.js';
import { claimGrants, type OAuthOptions } from './grants.js';

function invalid() {
  return new OAuthError(OAuthErrorCode.InvalidToken, 'Invalid or expired access token');
}
function unavailable() {
  return new OAuthError(OAuthErrorCode.ServerError, 'Authorization service unavailable');
}

// Apply the same limits to discovery, JWKS and authenticated requests.
async function boundedFetch(url: string | URL, init: RequestInit = {}) {
  try {
    const response = await fetch(url, {
      ...init,
      redirect: 'error',
      signal: AbortSignal.timeout(5000),
    });
    const chunks: Uint8Array[] = [];
    let bytes = 0;
    if (response.body)
      for await (const chunk of response.body) {
        bytes += chunk.byteLength;
        if (bytes > 1024 * 1024) throw unavailable();
        chunks.push(chunk);
      }
    return new Response(bytes ? Buffer.concat(chunks) : null, {
      status: response.status,
      headers: response.headers,
    });
  } catch {
    throw unavailable();
  }
}

async function post(url: URL, authorization: string, body: URLSearchParams | string) {
  const response = await boundedFetch(url, {
    method: 'POST',
    headers: {
      authorization,
      'content-type':
        typeof body === 'string' ? 'application/json' : 'application/x-www-form-urlencoded',
    },
    body,
  });
  if (!response.ok) throw unavailable();
  try {
    const value = await response.json();
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw unavailable();
    return value as Record<string, unknown>;
  } catch {
    throw unavailable();
  }
}

function tokenScopes(payload: JWTPayload) {
  if (payload.scope !== undefined) {
    if (typeof payload.scope !== 'string') throw invalid();
    return expandMemoryScopes(payload.scope.split(/\s+/u).filter(Boolean));
  }
  if (!Array.isArray(payload.scp)) return [];
  return expandMemoryScopes(
    payload.scp
      .filter((item): item is string => typeof item === 'string')
      .map((item) => item.trim())
      .filter(Boolean),
  );
}

function jwtReader(uri: URL, issuer: string, audience: string) {
  const keys = createRemoteJWKSet(uri, {
    [customFetch]: async (url, init) => {
      const response = await boundedFetch(url, init);
      if (response.status !== 200) throw unavailable();
      return response;
    },
  });
  return async (token: string) => {
    try {
      const { payload, protectedHeader } = await jwtVerify(token, keys, {
        issuer,
        audience,
        requiredClaims: ['sub', 'exp'],
        algorithms: [
          'RS256',
          'RS384',
          'RS512',
          'PS256',
          'PS384',
          'PS512',
          'ES256',
          'ES384',
          'ES512',
          'EdDSA',
          'Ed25519',
        ],
      });
      const type = protectedHeader.typ?.toLowerCase();
      if (type && !['jwt', 'at+jwt', 'application/at+jwt', 'application/jwt'].includes(type))
        throw invalid();
      return payload;
    } catch (error) {
      if (error instanceof OAuthError) throw error;
      if (
        error instanceof errors.JWKSTimeout ||
        error instanceof errors.JWKSInvalid ||
        error instanceof SyntaxError
      )
        throw unavailable();
      throw invalid();
    }
  };
}

function introspectionReader(
  uri: URL,
  credentials: Extract<OAuthOptions['verifier'], { kind: 'introspection' }>,
  issuer: string,
  audience: string,
) {
  const encode = (value: string) => new URLSearchParams({ v: value }).toString().slice(2);
  const basic = Buffer.from(
    `${encode(credentials.clientId)}:${encode(credentials.clientSecret)}`,
  ).toString('base64');
  return async (token: string): Promise<JWTPayload> => {
    const data = await post(
      uri,
      `Basic ${basic}`,
      new URLSearchParams({ token, token_type_hint: 'access_token' }),
    );
    if (data.active === false) throw invalid();
    if (data.active !== true) throw unavailable();
    const audiences = Array.isArray(data.aud) ? data.aud : [data.aud];
    if (!audiences.every((value) => typeof value === 'string')) throw invalid();
    if (
      !audiences.includes(audience) ||
      (data.iss !== undefined && data.iss !== issuer) ||
      (data.nbf !== undefined && (typeof data.nbf !== 'number' || data.nbf > Date.now() / 1000))
    )
      throw invalid();
    return data;
  };
}

export async function createOAuthRuntime(config: AccessConfiguration) {
  const { oauthIssuer: issuer, oauthAudience: audience, httpPublicUrl, oauth } = config;
  if (!issuer || !audience || !httpPublicUrl || !oauth)
    throw new Error('OAuth configuration incomplete');
  const resource = new URL(httpPublicUrl);
  // The SDK validates the issuer but its OIDC schema omits RFC 7662 extensions.
  // Read the endpoint from that same document, never a second discovery request.
  let introspectionEndpoint: unknown;
  const metadata = await discoverAuthorizationServerMetadata(new URL(issuer), {
    fetchFn: async (url, init) => {
      const response = await boundedFetch(url, init);
      if (response.ok && oauth.verifier.kind === 'introspection') {
        const document = (await response.clone().json()) as Record<string, unknown>;
        introspectionEndpoint = document.introspection_endpoint;
      }
      return response;
    },
  });
  if (!metadata || metadata.issuer !== issuer)
    throw new Error('Missing or mismatched OAuth issuer metadata');
  const jwt = oauth.verifier.kind === 'jwt';
  const name = jwt ? 'jwks_uri' : 'introspection_endpoint';
  const value = jwt ? metadata.jwks_uri : introspectionEndpoint;
  if (typeof value !== 'string') throw new Error(`Issuer metadata must include ${name}`);
  const endpoint = secureServiceUrl(value, name, { allowQuery: true });
  const read =
    oauth.verifier.kind === 'jwt'
      ? jwtReader(endpoint, issuer, audience)
      : introspectionReader(endpoint, oauth.verifier, issuer, audience);

  const verifier: OAuthTokenVerifier = {
    async verifyAccessToken(token): Promise<AuthInfo> {
      const payload = await read(token);
      const subject = payload.sub;
      if (
        typeof subject !== 'string' ||
        !subject.trim() ||
        typeof payload.exp !== 'number' ||
        !Number.isFinite(payload.exp) ||
        payload.exp <= Date.now() / 1000 ||
        (payload.token_use !== undefined && payload.token_use !== 'access') ||
        (payload.token_type !== undefined && String(payload.token_type).toLowerCase() !== 'bearer')
      )
        throw invalid();
      const scopes = tokenScopes(payload);
      const level = globalLevelFromScopes(scopes);
      try {
        const grants = level ? claimGrants(oauth.grants, config.oauthAccessClaim, payload) : {};
        const clientId =
          [payload.client_id, payload.azp, subject].find(
            (v): v is string => typeof v === 'string' && !!v.trim(),
          ) ?? subject;
        return {
          token,
          clientId,
          scopes,
          expiresAt: payload.exp,
          resource,
          extra: oauthAuthExtra({
            mode: 'oauth',
            principal: subject,
            globalLevel: level ?? 'read',
            grants,
          }),
        };
      } catch {
        throw invalid();
      }
    },
  };
  return { metadata, verifier };
}

export async function externalGrants(
  source: Extract<OAuthOptions['grants'], { kind: 'external' }>,
  issuer: string,
  subject: string,
  resource: string,
) {
  const data = await post(
    source.url,
    `Bearer ${source.token}`,
    JSON.stringify({ issuer, subject, resource }),
  );
  try {
    return parseAccessClaim(data);
  } catch {
    throw unavailable();
  }
}

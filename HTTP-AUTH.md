# HTTP authorization

Simple Memory is an OAuth resource server. Your provider handles accounts, login, client registration, consent and issuing tokens. Your deployment chooses how the server verifies an access token and where it gets space permissions. These choices are independent.

## Start with a protected deployment

```dotenv
SIMPLE_MEMORY_TRANSPORT=http
SIMPLE_MEMORY_ACCESS_MODE=oauth
SIMPLE_MEMORY_HTTP_PUBLIC_URL=https://memory.example.org/mcp
SIMPLE_MEMORY_OAUTH_ISSUER=https://identity.example.org
```

Serve the public URL over TLS. The application listens on plain HTTP, by default on 127.0.0.1:3000. Terminate TLS at a trusted proxy, forward the Authorization and MCP headers, and restrict access to the listener. Configure SIMPLE_MEMORY_HTTP_ALLOWED_ORIGINS with the exact browser origins you allow. Wildcard binds require an explicit list. Only use plain HTTP URLs for loopback development.

The server publishes `/.well-known/oauth-protected-resource/mcp`. Register the public URL as a resource with the issuer. Clients request tokens for this resource. The expected audience defaults to the exact public URL. Use SIMPLE_MEMORY_OAUTH_AUDIENCE only for a dedicated alternative resource identifier. Never reuse a login client ID or an audience shared by unrelated APIs. Configure the issuer to keep ID tokens and refresh tokens distinct from access tokens.

The default mode outside this example is `open`. Open grants unrestricted access, including behind a login proxy. Forwarded identity headers do not establish a principal. Keep the existing `fixed` mode for local stdio.

## Choose a token verifier

Set `SIMPLE_MEMORY_OAUTH_VERIFICATION` to one of the following values.

- **jwt** (default) discovers the issuer's jwks_uri. The server verifies the signature against the published public keys and checks the exact issuer, audience and validity window. Use signed access tokens, preferably with typ at+jwt. Generic JWT types and omitted types remain supported for existing installations. Publish new keys ahead of rotation and keep old keys available until outstanding tokens expire. Key caches can delay rotation.
- **introspection** accepts opaque or signed access tokens. The issuer must advertise introspection_endpoint. Set SIMPLE_MEMORY_OAUTH_CLIENT_ID and SIMPLE_MEMORY_OAUTH_CLIENT_SECRET for the server’s confidential client. Simple Memory uses HTTP Basic client authentication and sends a form POST with token and token_type_hint=access_token. The response must have active=true and the dedicated audience. Any returned iss must match the configured issuer. The issuer must only report eligible access tokens as active for this resource.

Both modes require a nonempty sub, numeric exp in epoch seconds, aud including the configured audience and appropriate scopes. An introspection provider may need to enable these fields. The verified subject determines the actor even if a tool caller supplies another ID. The space-separated scope string takes precedence. The server reads an scp string array only when scope is absent. If present, token_use must be access and token_type must be Bearer.

## Choose one source of space permissions

Set `SIMPLE_MEMORY_OAUTH_GRANT_SOURCE` to claim, mapping or external. Unset variables for unused options. Supply credentials through your deployment's secret management. Restart after changing settings or the mapping file.

### Direct claims

The default `claim` reads simple_memory_access from the JWT or introspection response. To change the top-level name set SIMPLE_MEMORY_OAUTH_ACCESS_CLAIM. An example of the relevant fields follows.

```json
{
  "scope": "memory:write",
  "simple_memory_access": {
    "spaces": { "alpha": "write", "shared": "read" }
  }
}
```

The grant claim is required. An empty spaces object grants no space access. JWT grants remain valid until token expiry. Introspection only reflects live changes when the issuer returns fresh grants.

### Local group or role mapping

Set the source to `mapping` and SIMPLE_MEMORY_OAUTH_MAPPING_FILE to a JSON file such as the following.

```json
{
  "claim": "groups",
  "mapping": {
    "engineering": { "shared": "read" },
    "project-alpha": { "alpha": "write" }
  }
}
```

The selected top-level claim may be a string or list of strings. Exact, case-sensitive matches contribute grants. Missing or unmatched groups give no permissions. When several groups grant the same space, the highest level wins. A new group assignment becomes visible when it appears in the verified claims.

### External service

Set the source to `external`, SIMPLE_MEMORY_OAUTH_GRANTS_URL to a trusted HTTPS endpoint and SIMPLE_MEMORY_OAUTH_GRANTS_TOKEN to a dedicated service credential. The server sends one JSON POST per tool call or resource read after validating the bearer token and scope. The Authorization header carries the separate service credential as a bearer token. The service must verify it.

```json
{
  "issuer": "https://identity.example.org",
  "subject": "alice",
  "resource": "https://memory.example.org/mcp"
}
```

Return HTTP 200 and a complete JSON grant map. Return `{"spaces":{}}` for a known decision to grant nothing.

```json
{ "spaces": { "alpha": "write", "shared": "read" } }
```

Identify users by issuer and subject together. Bind grants to the requested resource. The same map covers the entire request, including related memories. The next request obtains fresh permissions even with the same access token. No fallback to token grants occurs on failure.

## Access rules

The effective level is the lower of the OAuth scope and the space grant. Manage includes write and write includes read. An explicit space entry overrides the wildcard default, even when lower. Reserve `{"spaces":{"*":"manage"}}` for trusted administrators with memory:manage.

| Operation | Minimum access | Why |
| --- | --- | --- |
| Public metadata, /healthz, /readyz | Public | Discovery and monitoring before login |
| MCP initialization, discovery and listing tools or templates | memory:read | Enter the protected interface |
| List spaces, read memories, evidence, history, feedback and resources, search and traverse | Read on returned spaces | Limit results and counts to readable data |
| Create, revise, archive, restore, record feedback | Write on target | Change content or its state |
| Add or remove a link | Write on both endpoints | Change a relationship across spaces |
| Create, delete or restore a space, merge or permanently delete memories | Manage on affected spaces | Control lifecycle and irreversible operations |
| Ordinary memory_status | Read | Scope memory counts to accessible spaces |
| Server-wide diagnostics and active model probes | Wildcard manage | Restrict runtime details and resource use |

Protected space creation requires an explicit, preauthorized ID. An operator must grant access to new spaces through the selected source. For monitoring, check /healthz for 200 and /readyz for 200 or 503. Migrate consumers of version, database and worker information to authorized diagnostics. Public responses now contain only status or ready.

## Errors and verification

- HTTP 400 rejects malformed bearer credentials or access tokens in the URL. Send one Authorization header.
- HTTP 401 asks for a valid access token. Check the discovery challenge, issuer, audience, expiry and expected claims.
- HTTP 403 with insufficient_scope identifies the needed OAuth scope. An invalid Origin also returns 403. A space denial within a tool or resource can instead return an MCP error that hides object existence. Increasing scope cannot grant a missing space.
- Upstream failures stop the request. Check the configured metadata, credentials and service availability for HTTP 5xx. Remote calls reject redirects and limit responses to 1 MiB and five seconds per fetch. A failed discovery can prevent startup.

From a source checkout with dependencies installed, run `npm run probe:auth`. It builds the server and checks all six combinations on loopback with temporary keys, services and databases. The key rotation check waits for the verifier’s refresh cooldown. `npm run verify` includes the suite. No external accounts are required.

See [MCP authorization](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization), [Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http) and [OAuth introspection](https://www.rfc-editor.org/rfc/rfc7662.html).

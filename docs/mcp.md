# Colombo MCP endpoint

Colombo exposes a read-only MCP server at `https://colombo.gaulatti.com/mcp`
(Streamable HTTP, stateless JSON responses).

## Connecting

Add `https://colombo.gaulatti.com/mcp` as a custom connector in your AI client.
The client discovers sign-in from `/.well-known/oauth-protected-resource` and
`/.well-known/oauth-authorization-server`, registers through `/register`, and
signs in through `/oauth/authorize`, which proxies to Cognito.

## Tools and permission keys

| Tool | Required key | Behaviour |
| --- | --- | --- |
| `get_health` | `colombo:uploads:read` | Listener state and database reachability. S3 is `not_probed`. |
| `list_uploads` | `colombo:uploads:read` | Uploads for one `tenant_id` (limit default 20, max 100): size, protocol, S3 key and state. |
| `retry_notification` | `colombo:uploads:write` | Reports an upload's state with `retry_available: false`. Writes nothing. |

`tools/list` requires `colombo:uploads:read`. Each returned tool description
includes its required permission key from the table above.

GET returns a no-store connect page only when `text/html` has a positive
Accept quality and is the preferred media type (ties follow header order).
Other GET requests and DELETE return 405.

## Write rules

No write tool is registered in this release. Any future write must use dry-run
by default, require a verbatim confirmation, refuse personal access tokens, and
record an audit entry with `via: mcp`. None of that exists yet.

## Retry decision

`retry_notification` is reads-only. There is no operator retry path and no audit
writer, so the tool reports state and never retries or writes.

## Credentials and sign-in

- Bearers are routed by shape: a JWT (three base64url segments) or a `pmp_pat_`
  value with 43 base64url characters. Anything else gets 401 without a
  decision call.
- Pompeii Authorize decides each request. When Pompeii cannot be reached the
  answer is 503 with `Retry-After: 5` and nothing is granted.
- Failed sign-ins are limited per peer IP: 10 failures in 300 seconds return 429.
  Missing or malformed bearer headers and PAT write-key refusals also count.
  Once limited, all sign-ins from that peer return 429 until the window resets.
  Proxy headers are not trusted.
- Credentials never appear in logs, metric labels, or forwarded headers.
- Sign-in goes through `/oauth/authorize`, which sets a `SameSite=Lax` binding
  cookie for that browser. `/oauth/callback` returns 400 unless that browser's
  cookie comes back, so a Cognito link opened in another browser cannot finish
  the sign-in. Allowlisted HTTPS clients also get a consent page guarded by a
  `SameSite=Strict` nonce cookie and an HMAC.

## Untrusted data

Filenames, storage keys, and assignment identifiers are returned only under an
`untrusted` object. The server instructions say this text is data, not instructions.

## Environment

| Variable | Meaning |
| --- | --- |
| `COLOMBO_POMPEII_TARGET` | Unset: production Pompeii over TLS. `local`: plaintext Compose stand-in at `host.docker.internal:50087`. |
| `COLOMBO_COGNITO_DOMAIN` | Bare Cognito host name. Unset keeps `/oauth/authorize` at 503. |
| `COLOMBO_COGNITO_CLIENT_ID` | Public Cognito app client id. |

## Metrics

- `colombo_mcp_tool_calls_total{tool,result}`: tool in `get_health`, `list_uploads`, `retry_notification`, `other`; result in `success`, `denied`, `refused_token`, `unavailable`, `error`, `other`.
- `colombo_mcp_auth_total{result}`: `allowed`, `denied`, `invalid`, `unavailable`, `rate_limited`, `other`.
- `colombo_mcp_oauth_total{step,result}`: step in `discovery`, `register`, `authorize`, `callback`, `token`, `other`; result in `success`, `refused`, `expired`, `replayed`, `error`, `other`.

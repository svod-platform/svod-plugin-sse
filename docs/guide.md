# SSE integration guide

[Back to README](../README.md)

## Compose the server

SSE is an embedded library. The `sse` plugin is enabled by default when included in the product; it requires kernel 0.4, Event Bus 0.4, Authentication 0.5, RBAC 0.1 and their runtime ports. The plugin supplies a shared feed and connection limiter (internal `SseHub`), its HTTP route and OpenAPI definition. It owns no database tables.

In the product composition, include `JobsPgPlugin`, `EventBusPlugin::with_channel("example:events")`, authentication core and the product's chosen login methods, the Settings provider required by authentication, `RbacPlugin::core()` and `SsePlugin`. The host must initialize PostgreSQL storage. Use the same Redis live channel for replicas of the same application if cross-replica delivery is needed. See the [event bus guide](https://github.com/svod-platform/svod-plugin-eventbus) and [auth repository](https://github.com/svod-platform/svod-plugin-auth).

## HTTP subscription

The standard host mounts `GET /api/v1/events`. The client must be an authenticated non-guest with a nonempty stable UID. The stream supports an active authenticated session or an `Authorization` header recognized by the normal API/OIDC identity resolver. The authorization header is not a query string parameter. Never put credentials into subscription URLs.

All filters are optional and combined:

| Query parameter | Meaning |
| --- | --- |
| `kinds` | Comma-separated event kinds, e.g. `notification,svod.published`; maximum 16. |
| `source` | Exact publisher source; requires `events.subscribe` for that source. |
| `instance` | Dynamic installation UUID; requires `source`. |
| `topic` | Exact topic name. |
| `version` | Positive version integer; requires `topic`. |

Names must be 1–128 bytes and contain ASCII letters, digits, dot, underscore or hyphen. The total `kinds` string can be at most 2063 bytes. Invalid combinations, unknown query fields, or malformed cursors are rejected.

Examples:

```sh
curl -N "${BASE_URL}/api/v1/events?kinds=notification" \
  -H "Authorization: Bearer ${API_TOKEN}"

curl -N "${BASE_URL}/api/v1/events?kinds=svod.published&source=svod.auth&topic=user.created&version=1" \
  -H "Authorization: Bearer ${API_TOKEN}"
```

Successful connections return `text/event-stream`. HTTP 401 means an authenticated identity was not accepted; 403 means the selected source or request is forbidden. Capacity rejection is HTTP 429 with `Retry-After: 5`, and the host returns 503 when draining. Use backoff rather than immediately opening many connections.

## Stream protocol

```
event: ready
id: 00000000-0000-4000-8000-000000000001
retry: 3000
data: {}

id: 00000000-0000-4000-8000-000000000002
data: {"eventId":"00000000-0000-4000-8000-000000000002","kind":"svod.published","objectId":"00000000-0000-0000-0000-000000000000","code":"","message":"","actor":"","occurredAt":"2026-01-01T10:00:00Z","audienceRoles":[],"audienceUsers":[],"origin":{"source":"svod.auth","instance":null,"topic":"user.created","version":1}}
```

The UUIDs and timestamp are illustrative. A new subscription receives a `ready` frame establishing the initial cursor. Regular records are unnamed JSON messages with an `id`; the message body uses the kernel's camelCase `Event` fields. Event origin metadata identifies a contract and version. Durable publication payloads and idempotency keys are never included in the publication signal.

A product may use event kinds such as `notification`, `svod.published`, `plugin-host.published`, `live` and `jobs.changed`; treat them as explicit hints and use your product's REST or GraphQL API as the source of truth.

### Resume and recovery

Reconnect using exactly one `Last-Event-ID` header containing the most recently received UUID. The server will replay subsequent records only if the cursor is still in its current in-memory window. A native EventSource tracks this header automatically on reconnect. A fresh server process or a different replica may not recognize the cursor even when Redis delivers the same live events.

If the cursor is unknown, too old, or invalidated by an event bridge interruption or buffer overrun, the server sends:

```
event: reset
id: 00000000-0000-4000-8000-000000000003
data: {"reason":"replay_unavailable"}
```

On reset, discard assumptions about missing changes and refetch current authorized state from REST or GraphQL. Continue from the new stream cursor. This is bounded replay, not guaranteed history. If a data refresh itself overlaps new events, coalesce invalidations and refresh again rather than losing them.

Unfiltered administrative streams may also receive named `state` frames (without cursor IDs). The body contains `component: "sse"`, state `ready` or `degraded`, and reason `bridge_gap`, `overrun`, `closed` or `recovered`.

### Browser integration

A cookie-authenticated browser client can use the native EventSource API:

```javascript
const stream = new EventSource("/api/v1/events?kinds=notification");

stream.addEventListener("ready", () => refreshInbox());
stream.onmessage = ({ data }) => {
  const event = JSON.parse(data);
  if (event.kind === "notification") refreshInbox();
};
stream.addEventListener("reset", () => refreshInbox());
// A network error normally triggers EventSource's reconnect.
// Call stream.close() when the user signs out or the component is disposed.
```

Here `refreshInbox()` represents the application's authenticated inbox fetch, which should be coalesced under burst traffic. For a bearer-only client, use a streaming fetch/SSE implementation that supports custom headers and persists the cursor: native EventSource does not take arbitrary Authorization headers. Do not treat a successful stream open as permission to use a protected resource elsewhere.

## Access checks

The server revalidates the credential periodically and before delivering matching records. A revoked credential or explicitly forbidden source closes the stream. Source metadata is checked against the current event contract and, where applicable, an allowed recipient group. A private notification's recipient UID must match. Ordinary role and login audiences are unioned; other recipients' addressing metadata is redacted. Job tracking signals are restricted to the stable UID owner.

Events referencing a non-nil object UUID require the product's `LiveObjectAccess` service to affirm visibility; if the port is absent the record is hidden, including from replay. Implement object access in the domain owner, not in the live transport. Some sensitive account events are reserved for administrators or the affected user. These checks complement, rather than replace, authorization on the product's HTTP resource endpoints.

## Runtime settings

All values are parsed as positive integers at plugin startup. Invalid values stop plugin initialization instead of silently disabling limits.

| Environment variable | Default | Allowed range |
| --- | ---: | --- |
| `SVOD_SSE_REPLAY_CAPACITY` | 1024 | 1–65536 |
| `SVOD_SSE_MAX_PER_USER` | 4 | 1–1024 |
| `SVOD_SSE_MAX_CONNECTIONS` | 256 | 1–65536 |
| `SVOD_SSE_CHECK_SECONDS` | 15 | 1–300 |

The replay window is shared by all clients in a process. Limits are per running process, not global across a cluster; the per-user counter is keyed by stable UID. Connections release their permit when closed. Keep-alive comments use the shorter of the check interval or 15 seconds.

Use proxy settings that allow streaming rather than buffering and do not cache or transform the response. The route sets `Cache-Control: private, no-store, no-transform` and `X-Accel-Buffering: no`. Configure adequate proxy idle timeouts. During a graceful shutdown the transport stops its stream; clients can reconnect to a healthy instance.

## Development and verification

With sibling source checkouts:

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
```

Unit tests exercise input filters and cursor validation, owner checks, audience redaction, replay boundaries, feed gaps, and connection limits. For a host-level smoke test, open a stream as an authorized test account, emit a permitted event, verify delivery, reconnect with its UUID, then force a stale cursor and confirm the client refreshes on reset. Also test a denied source and revoked session; do not test against actual private production activity.

Implementation references: [HTTP route and settings](../src/lib.rs), [access policy](../src/access.rs), [feed/replay and limits](../src/feed.rs).

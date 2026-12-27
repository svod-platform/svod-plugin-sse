# SVOD Server-Sent Events

Authenticated real-time HTTP streaming for applications built on [SVOD](https://github.com/svod-platform). Consume live notifications, publication metadata and state-change hints without polling continuously.

This plugin exposes the [Event Bus](https://github.com/svod-platform/svod-plugin-eventbus) to authorized clients; it is not a durable event log or a WebSocket server.

## What it provides

- Authenticated `GET /api/v1/events` stream with optional event kind and source/topic filters.
- Bounded in-memory replay with `Last-Event-ID` and explicit reset frames when replay is unavailable.
- Recipient, role, group and resource checks on live delivery and replay.
- Per-process and per-user connection limits, periodic credential revalidation and keep-alive comments.
- OpenAPI route metadata and administrative feed health alerts.

## Getting started

Use kernel 0.4, Event Bus 0.4, Authentication 0.5 and RBAC 0.1. The host must provide authenticated identity, and the Event Bus needs PostgreSQL with Jobs PG. If using object-related live events, the product also needs a `LiveObjectAccess` provider.

After including this crate in the product's Cargo dependencies, register the plugin:

```rust
registry.register(Box::new(svod_plugin_sse::SsePlugin));
```

For source development, check out compatible repositories as siblings with a current Rust stable toolchain. Install `libpq-dev` on Debian/Ubuntu for the PostgreSQL-dependent crates.

```sh
mkdir svod && cd svod
for repo in svod-kernel svod-tracing svod-plugin-auth svod-plugin-rbac svod-plugin-sse; do
  git clone "https://github.com/svod-platform/${repo}.git"
done
cd svod-plugin-sse
cargo test --locked
```

In a running configured host, open a stream with a bearer credential:

```sh
curl --no-buffer "${BASE_URL}/api/v1/events?kinds=notification" \
  -H "Authorization: Bearer ${API_TOKEN}"
```

For cookie-authenticated web applications, use the browser's native EventSource. See the [integration guide](docs/guide.md) for events, replay, permissions, operational settings and client behavior.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.

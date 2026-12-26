//! Authenticated live updates over Server-Sent Events.
mod access;
mod feed;

use std::{convert::Infallible, sync::Arc, time::Duration};

use anyhow::{Context, ensure};
use axum::{
    Extension, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event as Frame, KeepAlive},
    },
    routing::get,
};
use futures_util::stream;
use serde::Deserialize;
use svod_kernel::{
    AppState,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    events::{Event, EventBus},
    platform::{Platform, Port},
    plugin::{Plugin, PluginDep, PluginManifest},
    runtime,
    session::CurrentUser,
    telemetry,
};
use svod_plugin_auth::sessions::{Current, Sessions};
use tokio::time::{Instant, Interval, MissedTickBehavior};
use utoipa::{IntoParams, OpenApi};
use uuid::Uuid;

use access::Credential;
use feed::{Cursor, Feed, Item, Limits, Permit};

pub struct SsePlugin;

struct Hub {
    feed: Feed,
    limits: Arc<Limits>,
    check: Duration,
}
svod_kernel::port!(Hub, "SseHub");

fn setting(name: &'static str, default: usize, max: usize) -> anyhow::Result<usize> {
    let value = match std::env::var(name) {
        Ok(s) => s.trim().parse().context(name)?,
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => return Err(error).context(name),
    };
    ensure!((1..=max).contains(&value), "{name}: expected 1..={max}");
    Ok(value)
}

#[async_trait::async_trait]
impl Plugin for SsePlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "sse",
            name: "Server-Sent Events",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[
                PluginDep {
                    id: "eventbus",
                    version: "0.4",
                },
                PluginDep {
                    id: "auth",
                    version: "0.5",
                },
                PluginDep {
                    id: "rbac",
                    version: "0.1",
                },
            ],
            default_enabled: true,
            requires: &[<dyn EventBus>::NAME, Sessions::NAME, "RbacPolicy"],
            provides: &[Hub::NAME],
            features: &["events", "sse"],
        }
    }

    async fn provide_ports(&self, platform: &mut Platform) -> anyhow::Result<()> {
        let capacity = setting("SVOD_SSE_REPLAY_CAPACITY", 1024, 65536)?;
        let limits = Limits::new(
            setting("SVOD_SSE_MAX_PER_USER", 4, 1024)?,
            setting("SVOD_SSE_MAX_CONNECTIONS", 256, 65536)?,
        );
        let check = Duration::from_secs(setting("SVOD_SSE_CHECK_SECONDS", 15, 300)? as u64);
        let feed = Feed::start(platform.require::<dyn EventBus>().subscribe(), capacity);
        platform.provide(Arc::new(Hub {
            feed,
            limits,
            check,
        }));
        Ok(())
    }

    fn routes(&self) -> Router<AppState> {
        Router::new().route("/events", get(events_stream))
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        Some(Api::openapi())
    }
}

#[derive(OpenApi)]
#[openapi(paths(events_stream))]
struct Api;

#[derive(Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct Filter {
    /// Comma-separated event kinds, e.g. plugin-host.published,notification (up to 16).
    kinds: Option<String>,
    /// Source ID. Requires events.subscribe on this source.
    source: Option<String>,
    /// Installation UUID. Requires source.
    instance: Option<Uuid>,
    /// Exact topic name.
    topic: Option<String>,
    /// Positive topic version. Requires topic.
    version: Option<u32>,
}

impl Filter {
    fn validate(&self) -> ApiResult<()> {
        fn valid(s: &str) -> bool {
            (1..=128).contains(&s.len())
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
        }
        if self.kinds.as_ref().is_some_and(|k| {
            k.len() > 2063 || k.split(',').count() > 16 || !k.split(',').all(valid)
        }) || self.source.as_deref().is_some_and(|s| !valid(s))
            || self.topic.as_deref().is_some_and(|s| !valid(s))
            || self.instance.is_some() && self.source.is_none()
            || self.version.is_some() && (self.topic.is_none() || self.version == Some(0))
        {
            return Err(AppError::BadRequest("Invalid SSE subscription".into()));
        }
        Ok(())
    }

    fn matches(&self, event: &Event) -> bool {
        if self
            .kinds
            .as_ref()
            .is_some_and(|k| !k.split(',').any(|kind| kind == event.kind))
        {
            return false;
        }
        let Some(origin) = &event.origin else {
            return self.source.is_none() && self.topic.is_none();
        };
        self.source.as_ref().is_none_or(|s| *s == origin.source)
            && self.instance.is_none_or(|id| Some(id) == origin.instance)
            && self
                .topic
                .as_ref()
                .is_none_or(|topic| *topic == origin.topic)
            && self.version.is_none_or(|v| v == origin.version)
    }

    async fn authorize(&self, state: &AppState, user: &AuthUser) -> ApiResult<()> {
        if let Some(source) = &self.source {
            access::subscribe(state, user, source).await?;
        }
        Ok(())
    }
}

fn resume_id(headers: &HeaderMap) -> ApiResult<Option<Uuid>> {
    let mut ids = headers.get_all("last-event-id").iter();
    let Some(value) = ids.next() else {
        return Ok(None);
    };
    if ids.next().is_none()
        && value.as_bytes().len() == 36
        && let Ok(id) = Uuid::try_parse_ascii(value.as_bytes())
    {
        return Ok(Some(id));
    }
    Err(AppError::BadRequest(
        "Expected one Last-Event-ID UUID".into(),
    ))
}

#[derive(serde::Serialize)]
struct StateAlert {
    component: &'static str,
    state: &'static str,
    reason: &'static str,
}

struct Connection {
    state: AppState,
    user: AuthUser,
    credential: Credential,
    filter: Filter,
    cursor: Cursor,
    check: Interval,
    _permit: Permit,
}

impl Connection {
    async fn next(&mut self) -> ApiResult<Option<Frame>> {
        let alerts = self.user.can(svod_kernel::authz::caps::ADMIN)
            && self.filter.source.is_none()
            && self.filter.topic.is_none()
            && self.filter.kinds.is_none();
        loop {
            let item = tokio::select! {
                biased;
                _ = self.check.tick() => {
                    self.credential.check(&self.state, &self.user).await?;
                    self.filter.authorize(&self.state, &self.user).await?;
                    continue;
                }
                item = self.cursor.recv(alerts) => item,
            };
            match item {
                None => return Ok(None),
                Some(Item::Reset(id)) => {
                    self.credential.check(&self.state, &self.user).await?;
                    self.filter.authorize(&self.state, &self.user).await?;
                    telemetry::count("sse", "replay_reset", 1);
                    return Ok(Some(
                        Frame::default()
                            .event("reset")
                            .id(id.to_string())
                            .data(r#"{"reason":"replay_unavailable"}"#),
                    ));
                }
                Some(Item::Alert(alert)) => {
                    self.credential.check(&self.state, &self.user).await?;
                    let frame = Frame::default()
                        .event("state")
                        .json_data(StateAlert {
                            component: "sse",
                            state: if alert.healthy() { "ready" } else { "degraded" },
                            reason: alert.label(),
                        })
                        .map_err(|_| AppError::Internal("SSE alert serialization failed".into()))?;
                    return Ok(Some(frame));
                }
                Some(Item::Record(record)) => {
                    if !self.filter.matches(&record) || !access::addressed(&record, &self.user) {
                        continue;
                    }
                    self.credential.check(&self.state, &self.user).await?;
                    if !access::visible(
                        &self.state,
                        &self.user,
                        &record,
                        self.filter.source.is_some(),
                    )
                    .await?
                    {
                        continue;
                    }
                    let mut event = record;
                    if !event.audience_users.is_empty()
                        || !event.audience_roles.is_empty()
                        || event.kind == "live"
                        || event.origin.as_ref().is_some_and(|o| {
                            o.recipient_uid.is_some() || o.recipient_group.is_some()
                        })
                    {
                        access::redact(Arc::make_mut(&mut event), &self.user);
                    }
                    let frame = Frame::default()
                        .id(event.event_id.to_string())
                        .json_data(event.as_ref())
                        .map_err(|_| AppError::Internal("SSE serialization failed".into()))?;
                    return Ok(Some(frame));
                }
            }
        }
    }
}

#[utoipa::path(get, path = "/api/v1/events", tag = "Events", operation_id = "subscribeEvents",
    description = "Authenticated SSE. ready establishes the cursor. Unnamed JSON messages contain kind and eventId, and origin (source, instance, topic, version) for publications. No publication payload or idempotency key. Resume after the last ID. On reset, refetch the current state via REST or GraphQL. Unfiltered administrator streams can receive a state frame when the local event feed degrades or recovers.",
    params(Filter, ("Last-Event-ID" = Option<Uuid>, Header, description = "Resume after this event")),
    responses(
        (status = 200, body = String, content_type = "text/event-stream",
            headers(("Cache-Control" = String), ("X-Accel-Buffering" = String))),
        (status = 400, description = "Invalid cursor or filter",
            content((String = "text/plain"), (svod_kernel::error::ErrorBody = "application/json"))),
        (status = 401), (status = 403),
        (status = 429, description = "Too many streams", headers(("Retry-After" = u32, description = "Seconds to wait"))),
        (status = 503)
    ))]
async fn events_stream(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    session: Option<Extension<Current>>,
    Query(filter): Query<Filter>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    if runtime::draining() {
        return Ok(StatusCode::SERVICE_UNAVAILABLE.into_response());
    }
    let credential = Credential::new(session.map(|s| s.0), &headers)?;
    filter.validate()?;
    let after = resume_id(&headers)?;
    filter.authorize(&state, &user).await?;
    let hub = state.require::<Hub>();
    let Some(permit) = hub.limits.acquire(user.uid()) else {
        telemetry::count("sse", "rejected_capacity", 1);
        return Ok((StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "5")]).into_response());
    };
    let cursor = hub.feed.subscribe(after);
    let mut check = tokio::time::interval_at(Instant::now() + hub.check, hub.check);
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let initial = cursor.initial;
    let conn = Connection {
        state,
        user,
        credential,
        filter,
        cursor,
        check,
        _permit: permit,
    };
    let request_id = telemetry::trace_id();
    let output = stream::unfold((initial, conn), move |(ready, mut conn)| async move {
        if runtime::draining() {
            return None;
        }
        let frame = if let Some(id) = ready {
            Frame::default()
                .event("ready")
                .id(id.to_string())
                .retry(Duration::from_secs(3))
                .data("{}")
        } else {
            let result = tokio::select! {
                biased;
                _ = runtime::shutdown() => return None,
                result = conn.next() => result,
            };
            match result {
                Ok(Some(frame)) => frame,
                Ok(None) => return None,
                Err(AppError::Unauthorized | AppError::Forbidden) => {
                    telemetry::count("sse", "revoked", 1);
                    return None;
                }
                Err(_) => {
                    telemetry::count("sse", "stream_failure", 1);
                    tracing::warn!(trace_id = ?request_id, "Closing SSE stream after failed state check");
                    return None;
                }
            }
        };
        Some((Ok::<_, Infallible>(frame), (None, conn)))
    });
    let mut response = Sse::new(output)
        .keep_alive(KeepAlive::new().interval(hub.check.min(Duration::from_secs(15))))
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, no-store, no-transform"),
    );
    response
        .headers_mut()
        .insert("x-accel-buffering", header::HeaderValue::from_static("no"));
    response.extensions_mut().insert(telemetry::ManagedSse);
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use svod_kernel::events::EventOrigin;

    #[test]
    fn filters_match_only_selected_contract_and_kinds() -> anyhow::Result<()> {
        let mut event = Event::admin("notification", String::new(), String::new(), String::new());
        let id = Uuid::new_v4();
        let mut filter = Filter {
            kinds: Some("notification,plugin-host.published".into()),
            source: Some("demo".into()),
            topic: Some("item.changed".into()),
            instance: Some(id),
            version: Some(1),
        };
        filter.validate()?;
        assert!(!filter.matches(&event));
        event.origin = Some(EventOrigin {
            source: "demo".into(),
            instance: Some(id),
            topic: "item.changed".into(),
            version: 1,
            recipient_uid: None,
            recipient_group: None,
        });
        assert!(filter.matches(&event));
        filter.version = Some(2);
        assert!(!filter.matches(&event));
        filter.version = None;
        filter.instance = Some(Uuid::new_v4());
        assert!(!filter.matches(&event));
        filter.source = None;
        assert!(filter.validate().is_err());
        filter.instance = None;
        filter.kinds = Some("notification,,live".into());
        assert!(filter.validate().is_err());
        Ok(())
    }

    #[test]
    fn duplicate_or_invalid_cursor_is_not_a_new_subscription() -> anyhow::Result<()> {
        let mut headers = HeaderMap::new();
        assert_eq!(resume_id(&headers)?, None);
        let id = Uuid::new_v4();
        headers.insert("last-event-id", id.to_string().parse()?);
        assert_eq!(resume_id(&headers)?, Some(id));
        headers.append("last-event-id", id.to_string().parse()?);
        assert!(resume_id(&headers).is_err());
        headers.insert("last-event-id", "oops".parse()?);
        assert!(resume_id(&headers).is_err());
        Ok(())
    }
}

use axum::{
    extract::FromRequestParts,
    http::{HeaderMap, Request, header, request::Parts},
};
use svod_kernel::{
    AppState,
    authz::caps,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    events::{Event, EventBus, LiveObjectAccess},
    jobs::TRACKED_JOB_CHANGED,
    session::CurrentUser,
};
use svod_plugin_auth::sessions::{Current, Sessions};

pub(super) enum Credential {
    Session(Current),
    Bearer(Box<Parts>),
}

impl Credential {
    pub fn new(session: Option<Current>, headers: &HeaderMap) -> ApiResult<Self> {
        if let Some(current) = session {
            return Ok(Self::Session(current));
        }
        let header = headers
            .get(header::AUTHORIZATION)
            .ok_or(AppError::Unauthorized)?;
        let (mut parts, _) = Request::new(()).into_parts();
        parts.headers.insert(header::AUTHORIZATION, header.clone());
        Ok(Self::Bearer(Box::new(parts)))
    }

    pub async fn check(&mut self, state: &AppState, user: &AuthUser) -> ApiResult<()> {
        let active = match self {
            Self::Session(current) => state.require::<Sessions>().is_active(current).await?,
            Self::Bearer(parts) => {
                // Reuse the same API/OIDC resolvers and precedence as ordinary HTTP requests.
                let Ok(CurrentUser(now)) = CurrentUser::from_request_parts(parts, state).await;
                !now.is_guest()
                    && now.uid == user.uid
                    && now.sub == user.sub
                    && now.role.key() == user.role.key()
            }
        };
        if active {
            Ok(())
        } else {
            Err(AppError::Unauthorized)
        }
    }
}

pub(super) async fn subscribe(state: &AppState, user: &AuthUser, source: &str) -> ApiResult<()> {
    svod_plugin_rbac::authorize(state, user, "events.subscribe", source).await
}

pub(super) fn addressed(event: &Event, user: &AuthUser) -> bool {
    if event.kind == TRACKED_JOB_CHANGED {
        return event.origin.is_none()
            && !user.is_guest()
            && !user.uid().is_empty()
            && matches!(event.audience_users.as_slice(), [uid] if uid == user.uid());
    }
    if event
        .origin
        .as_ref()
        .and_then(|origin| origin.recipient_uid.as_deref())
        .is_some_and(|uid| uid != user.uid())
    {
        return false;
    }
    if (event.kind == "auth" || event.code == "password_reset_request") && !user.can(caps::ADMIN) {
        return false;
    }
    if event.kind.starts_with("user.") && event.code != user.sub && !user.can(caps::ADMIN) {
        return false;
    }
    if matches!(
        event.kind.as_str(),
        "plugin-host.published" | "svod.published"
    ) && event.origin.is_none()
    {
        return false;
    }
    (event.audience_users.is_empty() && event.audience_roles.is_empty())
        || event.audience_users.contains(&user.sub)
        || event.audience_roles.iter().any(|role| user.role.is(role))
}

pub(super) async fn visible(
    state: &AppState,
    user: &AuthUser,
    event: &Event,
    explicit_source: bool,
) -> ApiResult<bool> {
    if let Some(origin) = &event.origin {
        match subscribe(state, user, &origin.source).await {
            Ok(()) => {}
            Err(AppError::Forbidden) if !explicit_source => return Ok(false),
            Err(error) => return Err(error),
        }
        if !state
            .require::<dyn EventBus>()
            .router()
            .has_origin(state, origin)
        {
            return Ok(false);
        }
        if let Some(group) = &origin.recipient_group
            && !svod_plugin_rbac::groups(state, user).await?.contains(group)
        {
            return Ok(false);
        }
    }
    if !event.object_id.is_nil() {
        let Some(access) = state.get::<dyn LiveObjectAccess>() else {
            return Ok(false);
        };
        return access
            .visible(user, event.object_id, event.version_id)
            .await;
    }
    Ok(true)
}

pub(super) fn redact(event: &mut Event, user: &AuthUser) {
    if event.kind == TRACKED_JOB_CHANGED {
        event.audience_users.clear();
    } else {
        event.audience_users.retain(|login| login == &user.sub);
    }
    event.audience_roles.retain(|role| user.role.is(role));
    if let Some(origin) = &mut event.origin {
        origin.recipient_uid = None;
        origin.recipient_group = None;
    }
    // Generic write hints may contain an object path, login or connection ID.
    if event.kind == "live" && !user.can(caps::ADMIN) {
        event.code.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use svod_kernel::{domain::access::Role, events::EventOrigin};

    #[test]
    fn jobs_reach_only_the_uid_owner_even_after_login_change() {
        let mut user = AuthUser::guest(Some(std::sync::Arc::new(svod_plugin_rbac::role_model())));
        user.uid = "owner-uid".into();
        user.sub = "new-login".into();
        user.role = Role::new("member");
        let mut event = Event::admin(
            TRACKED_JOB_CHANGED,
            String::new(),
            String::new(),
            String::new(),
        );
        assert!(!addressed(&event, &user));
        event.audience_users.push(user.uid.clone());
        event.audience_roles.push("member".into());
        assert!(super::super::Filter::default().matches(&event));
        assert!(addressed(&event, &user));
        user.sub = user.uid.clone();
        user.uid = "other-uid".into();
        assert!(!addressed(&event, &user));
        redact(&mut event, &user);
        assert!(event.audience_users.is_empty());
    }

    #[test]
    fn role_and_login_targets_are_a_union_but_uid_is_mandatory() {
        let mut user = AuthUser::guest(Some(std::sync::Arc::new(svod_plugin_rbac::role_model())));
        user.uid = "uid-a".into();
        user.sub = "alice".into();
        user.role = Role::new("member");
        let mut event = Event::admin("notification", String::new(), String::new(), String::new());
        assert!(addressed(&event, &user));
        event.audience_roles.push("admin".into());
        assert!(!addressed(&event, &user));
        event.audience_users = vec!["alice".into(), "bob".into()];
        assert!(addressed(&event, &user));
        event.origin = Some(EventOrigin {
            source: "demo".into(),
            instance: None,
            topic: "item.added".into(),
            version: 1,
            recipient_uid: Some("uid-b".into()),
            recipient_group: Some("finance".into()),
        });
        assert!(!addressed(&event, &user));
        user.uid = "uid-b".into();
        assert!(addressed(&event, &user));
        redact(&mut event, &user);
        assert_eq!(event.audience_users, ["alice"]);
        assert!(
            event
                .origin
                .as_ref()
                .is_some_and(|o| o.recipient_group.is_none())
        );
        assert!(event.audience_roles.is_empty());
        assert!(
            event
                .origin
                .is_some_and(|origin| origin.recipient_uid.is_none())
        );
    }
}

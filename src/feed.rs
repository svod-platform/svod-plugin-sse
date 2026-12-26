use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, PoisonError},
    time::Instant,
};

use svod_kernel::{events::Event, runtime, telemetry};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

// A single rolling window per application, never a queue per browser tab.
struct Window {
    records: VecDeque<Arc<Event>>,
    boundary: Uuid,
    next: u64,
    capacity: usize,
    alert: Option<(u64, Alert)>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Alert {
    BridgedGap,
    Overrun,
    Closed,
    Recovered,
}

impl Alert {
    pub fn label(self) -> &'static str {
        match self {
            Self::BridgedGap => "bridge_gap",
            Self::Overrun => "overrun",
            Self::Closed => "closed",
            Self::Recovered => "recovered",
        }
    }

    pub fn healthy(self) -> bool {
        self == Self::Recovered
    }
}

impl Window {
    fn first(&self) -> u64 {
        self.next - self.records.len() as u64
    }

    fn head(&self) -> Uuid {
        self.records
            .back()
            .map_or(self.boundary, |record| record.event_id)
    }

    fn append(&mut self, event: Event) {
        if self.records.len() == self.capacity
            && let Some(previous) = self.records.pop_front()
        {
            self.boundary = previous.event_id;
        }
        self.records.push_back(Arc::new(event));
        self.next += 1;
    }

    fn alert(&mut self, alert: Alert) {
        let version = self.alert.map_or(1, |(version, _)| version + 1);
        self.alert = Some((version, alert));
        telemetry::count("sse_alert", alert.label(), 1);
        telemetry::gauge("sse", "feed_healthy", i64::from(alert.healthy()));
    }

    fn gap(&mut self, alert: Alert) {
        self.records.clear();
        self.boundary = Uuid::new_v4();
        self.next += 1;
        self.alert(alert);
    }
}

pub(super) struct Feed(watch::Receiver<Window>);

impl Feed {
    pub fn start(mut input: broadcast::Receiver<Event>, capacity: usize) -> Self {
        let (tx, rx) = watch::channel(Window {
            records: VecDeque::new(),
            boundary: Uuid::new_v4(),
            next: 1,
            capacity,
            alert: None,
        });
        telemetry::gauge("sse", "feed_healthy", 1);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = runtime::shutdown() => break,
                    _ = tx.closed() => break,
                    result = input.recv() => match result {
                        Ok(event) if event.kind == svod_kernel::events::LIVE_GAP => {
                            tx.send_modify(|window| window.gap(Alert::BridgedGap));
                        }
                        Ok(event) => tx.send_modify(|window| {
                            if window.alert.is_some_and(|(_, alert)| !alert.healthy()) {
                                window.alert(Alert::Recovered);
                            }
                            window.append(event);
                        }),
                        Err(broadcast::error::RecvError::Lagged(count)) => {
                            tracing::warn!(count, "SSE: event bus overrun");
                            telemetry::count("sse", "discarded_events", count);
                            tx.send_modify(|window| window.gap(Alert::Overrun));
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            tx.send_modify(|window| window.alert(Alert::Closed));
                            break;
                        }
                    }
                }
            }
        });
        Self(rx)
    }

    pub fn subscribe(&self, after: Option<Uuid>) -> Cursor {
        let rx = self.0.clone();
        let (next, initial) = {
            let window = rx.borrow();
            match after {
                None => (window.next, Some(window.head())),
                Some(id) if id == window.boundary => (window.first(), None),
                Some(id) => {
                    let next = window
                        .records
                        .iter()
                        .position(|event| event.event_id == id)
                        .map_or(0, |index| window.first() + index as u64 + 1);
                    (next, None)
                }
            }
        };
        Cursor {
            rx,
            next,
            initial,
            seen_alert: 0,
        }
    }
}

pub(super) struct Cursor {
    pub initial: Option<Uuid>,
    rx: watch::Receiver<Window>,
    next: u64,
    seen_alert: u64,
}

pub(super) enum Item {
    Reset(Uuid),
    Record(Arc<Event>),
    Alert(Alert),
}

impl Cursor {
    pub async fn recv(&mut self, alerts: bool) -> Option<Item> {
        loop {
            {
                let window = self.rx.borrow_and_update();
                if self.next < window.first() {
                    self.next = window.next;
                    return Some(Item::Reset(window.head()));
                }
                if alerts
                    && let Some((version, alert)) = window.alert
                    && version > self.seen_alert
                {
                    self.seen_alert = version;
                    return Some(Item::Alert(alert));
                }
                if let Some(record) = window.records.get((self.next - window.first()) as usize) {
                    self.next += 1;
                    return Some(Item::Record(record.clone()));
                }
            }
            self.rx.changed().await.ok()?;
        }
    }
}

#[derive(Default)]
struct Counts {
    total: usize,
    users: HashMap<String, usize>,
}

pub(super) struct Limits {
    per_user: usize,
    total: usize,
    counts: Mutex<Counts>,
}

impl Limits {
    pub fn new(per_user: usize, total: usize) -> Arc<Self> {
        Arc::new(Self {
            per_user,
            total,
            counts: Mutex::default(),
        })
    }

    pub fn acquire(self: &Arc<Self>, uid: &str) -> Option<Permit> {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        if counts.total >= self.total
            || counts.users.get(uid).copied().unwrap_or(0) >= self.per_user
        {
            return None;
        }
        *counts.users.entry(uid.to_owned()).or_default() += 1;
        counts.total += 1;
        telemetry::add_gauge("sse", "connections", 1);
        Some(Permit {
            limits: self.clone(),
            uid: uid.to_owned(),
            started: Instant::now(),
        })
    }
}

pub(super) struct Permit {
    limits: Arc<Limits>,
    uid: String,
    started: Instant,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut counts = self
            .limits
            .counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        counts.total -= 1;
        telemetry::add_gauge("sse", "connections", -1);
        telemetry::observe("sse_connection", "lifetime", self.started.elapsed(), true);
        if let Some(n) = counts.users.get_mut(&self.uid) {
            *n -= 1;
            if *n == 0 {
                counts.users.remove(&self.uid);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(name: &str) -> Event {
        Event::admin(name, String::new(), String::new(), String::new())
    }

    #[tokio::test]
    async fn resume_then_follow_without_loss_or_duplicate() -> anyhow::Result<()> {
        let (tx, rx) = broadcast::channel(8);
        let feed = Feed::start(rx, 2);
        let mut first = feed.subscribe(None);
        let mut slow = feed.subscribe(None);
        let initial = slow.initial;
        let mut from_ready = feed.subscribe(initial);
        let a = event("a");
        let id = a.event_id;
        tx.send(a)?;
        tx.send(event("b"))?;
        assert!(matches!(first.recv(false).await, Some(Item::Record(e)) if e.kind == "a"));
        assert!(matches!(first.recv(false).await, Some(Item::Record(e)) if e.kind == "b"));
        assert!(matches!(from_ready.recv(false).await, Some(Item::Record(e)) if e.kind == "a"));
        let mut resumed = feed.subscribe(Some(id));
        let mut new = feed.subscribe(None);
        tx.send(event("c"))?;
        drop(tx);
        assert!(matches!(resumed.recv(false).await, Some(Item::Record(e)) if e.kind == "b"));
        for cursor in [&mut new, &mut resumed] {
            assert!(matches!(cursor.recv(false).await, Some(Item::Record(e)) if e.kind == "c"));
            assert!(cursor.recv(false).await.is_none());
        }
        assert!(matches!(slow.recv(false).await, Some(Item::Reset(_))));
        assert!(matches!(
            feed.subscribe(initial).recv(false).await,
            Some(Item::Reset(_))
        ));
        assert!(
            matches!(feed.subscribe(Some(id)).recv(false).await, Some(Item::Record(e)) if e.kind == "b")
        );
        Ok(())
    }

    #[tokio::test]
    async fn upstream_gap_invalidates_history() -> anyhow::Result<()> {
        let (tx, rx) = broadcast::channel(8);
        let feed = Feed::start(rx, 8);
        let mut cursor = feed.subscribe(None);
        let first = event("a");
        let after = first.event_id;
        tx.send(first)?;
        assert!(matches!(cursor.recv(false).await, Some(Item::Record(_))));
        tx.send(event(svod_kernel::events::LIVE_GAP))?;
        assert!(matches!(cursor.recv(false).await, Some(Item::Reset(_))));
        assert!(matches!(
            feed.subscribe(Some(after)).recv(false).await,
            Some(Item::Reset(_))
        ));
        let mut operator = feed.subscribe(None);
        assert!(matches!(
            operator.recv(true).await,
            Some(Item::Alert(Alert::BridgedGap))
        ));
        tx.send(event("b"))?;
        assert!(matches!(cursor.recv(false).await, Some(Item::Record(e)) if e.kind == "b"));
        assert!(matches!(
            operator.recv(true).await,
            Some(Item::Alert(Alert::Recovered))
        ));
        Ok(())
    }

    #[test]
    fn slots_follow_response_lifetime_and_user_id() {
        let limits = Limits::new(1, 2);
        let first = limits.acquire("one");
        assert!(first.is_some());
        assert!(limits.acquire("one").is_none());
        let second = limits.acquire("two");
        assert!(second.is_some());
        assert!(limits.acquire("three").is_none());
        drop(first);
        assert!(limits.acquire("three").is_some());
        drop(second);
        assert!(limits.acquire("one").is_some());
    }
}

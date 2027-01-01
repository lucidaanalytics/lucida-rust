//! What the device client holds in memory, and the part of it that is persisted ([`Data`]).

use std::collections::{HashMap, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::core::{Lru, Resolved, uuid7};

const SESSION_IDLE_MS: u64 = 30 * 60_000;
const SESSION_MAX_MS: u64 = 24 * 3_600_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Identity {
    pub distinct_id: String,
    pub anon_id: String,
    pub device_id: String,
    pub identified: bool,
}

impl Default for Identity {
    fn default() -> Self {
        let id = uuid7();
        Self {
            distinct_id: id.clone(),
            anon_id: id,
            device_id: uuid7(),
            identified: false,
        }
    }
}

impl Identity {
    /// A fresh anonymous visitor on the same device.
    pub fn reset(&mut self) {
        let device_id = std::mem::take(&mut self.device_id);
        *self = Self {
            device_id,
            ..Self::default()
        };
    }

    /// The pre-identify id, only while it differs from the current one.
    pub fn prior_anon(&self) -> Option<String> {
        (self.identified && self.anon_id != self.distinct_id).then(|| self.anon_id.clone())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct Session {
    pub id: String,
    start: u64,
    last: u64,
}

impl Session {
    /// The current session id, rotated after 30 minutes idle or 24 hours.
    pub fn touch(&mut self, now: u64) -> String {
        if self.id.is_empty()
            || now.abs_diff(self.last) > SESSION_IDLE_MS
            || now.abs_diff(self.start) > SESSION_MAX_MS
        {
            self.id = uuid7();
            self.start = now;
        }
        self.last = now;
        self.id.clone()
    }
}

/// Persisted only while analytics consent is granted.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Data {
    pub identity: Identity,
    pub session: Session,
    pub groups: Map<String, Value>,
    pub queue: VecDeque<Value>,
    /// The last `POST /v1/flags` response.
    pub flags: Value,
    pub app_version: Option<String>,
}

#[derive(Default)]
pub(super) struct State {
    pub data: Data,
    /// The visitor's explicit decision; `None` until one was made.
    pub consent: Option<bool>,
    /// The platform asks not to be tracked: counts as no consent for this run.
    pub blocked: bool,
    /// The app is in the background: no request unless a flush or shutdown asks.
    pub held: bool,
    /// Sequence number of `data.queue[0]`, so an acknowledged batch is removed exactly.
    pub head: u64,
    /// Bumped when the identity changes: a flag response for the old one is ignored.
    pub epoch: u64,
    /// This run's server flags.
    pub fetched: Option<HashMap<String, Resolved>>,
    /// `(distinct_id, flag, value)` already reported.
    pub seen: Lru,
    /// The one record an identified person who opts out still sends.
    pub farewell: Option<Value>,
    pub dirty: bool,
    pub reload: bool,
    pub flush_req: bool,
    pub sending: bool,
    pub closed: bool,
    pub done: bool,
    /// When queued events are due.
    pub due: Option<Instant>,
    /// Set after a failed send; nothing but a flush or shutdown sends before it.
    pub backoff: Option<Instant>,
    pub attempt: u32,
}

impl State {
    pub fn granted(&self) -> bool {
        !self.blocked && self.consent == Some(true)
    }

    pub fn push(&mut self, event: Value, max: usize) {
        self.data.queue.push_back(event);
        while self.data.queue.len() > max {
            self.data.queue.pop_front();
            self.head += 1;
        }
        self.dirty = true;
    }

    /// Remove every event with a sequence number below `end`.
    pub fn ack(&mut self, end: u64) {
        while self.head < end && self.data.queue.pop_front().is_some() {
            self.head += 1;
        }
        self.dirty = true;
    }

    pub fn clear_queue(&mut self) {
        self.head += self.data.queue.len() as u64;
        self.data.queue.clear();
    }

    /// Forget the flags of the previous identity and ask for the new one's.
    pub fn identity_changed(&mut self) {
        self.epoch += 1;
        self.fetched = None;
        self.data.flags = Value::Null;
        self.reload = true;
        self.dirty = true;
    }
}

/// The `DO_NOT_TRACK` convention (consoledonottrack.com).
pub(super) fn do_not_track(value: Option<&str>) -> bool {
    value.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

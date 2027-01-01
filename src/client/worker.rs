//! The one background thread: persists, fetches flags and sends batches. The HTTP client lives only
//! here, so no caller (including one inside an async runtime) ever blocks on the network.

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::DeviceOptions;
use super::flags::request_body;
use super::state::State;
use super::store::Store;
use crate::core::{
    FlagState, MAX_BATCH, USER_AGENT, batch_payload, encode, lock, parse_remote, parse_retry_after,
    retry_delay, retryable,
};

pub(super) struct Inner {
    pub api_key: String,
    pub opts: DeviceOptions,
    pub store: Store,
    pub state: Mutex<State>,
    pub cv: Condvar,
    pub flags: FlagState,
}

enum Job {
    Flags { body: Value, epoch: u64 },
    Farewell(Value),
    Batch { events: Vec<Value>, end: u64 },
    Exit,
}

struct Response {
    status: u16,
    retry_after: Option<Duration>,
    body: Vec<u8>,
}

fn post(http: &reqwest::blocking::Client, url: &str, payload: &Value) -> Response {
    let (url, body) = encode(url, payload);
    let req = http
        .post(url)
        .header("Content-Type", "application/json")
        .body(body);
    match req.send() {
        Ok(r) => Response {
            status: r.status().as_u16(),
            retry_after: parse_retry_after(
                r.headers().get("retry-after").and_then(|v| v.to_str().ok()),
            ),
            body: r.bytes().map(|b| b.to_vec()).unwrap_or_default(),
        },
        Err(_) => Response {
            status: 0,
            retry_after: None,
            body: Vec::new(),
        },
    }
}

impl Inner {
    /// Write `data` while consented. The caller holds the lock, so an opt out cannot be undone by a late write.
    pub fn persist(&self, s: &mut State) {
        s.dirty = false;
        if !s.granted() {
            return;
        }
        if let Err(e) = self.store.save(&s.data) {
            self.opts
                .report(&format!("could not write the queue: {e}"), &[]);
        }
    }

    fn send_due(&self, s: &State) -> bool {
        if s.data.queue.is_empty() || !s.granted() {
            return false;
        }
        if s.flush_req || s.closed {
            return true;
        }
        if s.held {
            return false;
        }
        match s.backoff {
            Some(until) => Instant::now() >= until,
            None => {
                s.data.queue.len() >= self.opts.flush_at
                    || s.due.is_some_and(|d| Instant::now() >= d)
            }
        }
    }

    fn next_job(&self) -> Job {
        let mut s = lock(&self.state);
        loop {
            if s.dirty {
                self.persist(&mut s);
            }
            if let Some(event) = s.farewell.take() {
                s.sending = true;
                return Job::Farewell(event);
            }
            if s.reload && s.granted() && !s.closed && !s.held {
                s.reload = false;
                if let Some(body) = request_body(self, &s) {
                    return Job::Flags {
                        body,
                        epoch: s.epoch,
                    };
                }
            }
            if self.send_due(&s) {
                s.sending = true;
                let n = s.data.queue.len().min(MAX_BATCH);
                return Job::Batch {
                    events: s.data.queue.iter().take(n).cloned().collect(),
                    end: s.head + n as u64,
                };
            }
            s.flush_req = false;
            self.cv.notify_all();
            if s.closed {
                return Job::Exit;
            }
            if !s.data.queue.is_empty() && s.due.is_none() {
                s.due = Some(Instant::now() + self.opts.flush_interval);
            }
            // no timer while held: an overdue one would spin
            let wake = (!s.data.queue.is_empty() && !s.held)
                .then(|| s.backoff.or(s.due))
                .flatten();
            s = match wake {
                Some(at) => {
                    self.cv
                        .wait_timeout(s, at.saturating_duration_since(Instant::now()))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                None => self.cv.wait(s).unwrap_or_else(PoisonError::into_inner),
            };
        }
    }

    /// Retryable failures keep the batch (the size cap bounds an offline queue); others drop it.
    fn settle(&self, events: &[Value], end: u64, r: &Response) {
        let ok = (200..300).contains(&r.status);
        let keep = !ok && retryable(r.status);
        let mut s = lock(&self.state);
        s.sending = false;
        s.due = None;
        if keep {
            s.backoff = Some(Instant::now() + retry_delay(s.attempt, r.retry_after));
            s.attempt = s.attempt.saturating_add(1);
            s.flush_req = false;
            if s.closed {
                // one attempt at shutdown; the rest is sent next launch
                s.done = true;
            }
        } else {
            s.ack(end);
            s.backoff = None;
            s.attempt = 0;
        }
        self.cv.notify_all();
        drop(s);
        if !ok && !keep {
            let msg = format!("dropped {} events (status {})", events.len(), r.status);
            self.opts.report(&msg, events);
        }
    }

    fn apply_flags(&self, epoch: u64, r: &Response) {
        if r.status != 200 {
            return;
        }
        let Ok(j) = serde_json::from_slice::<Value>(&r.body) else {
            return;
        };
        let mut s = lock(&self.state);
        if s.epoch != epoch || !s.granted() || j["quota_limited"] == true {
            return;
        }
        s.fetched = Some(parse_remote(&j));
        s.data.flags = j;
        s.dirty = true;
    }

    fn run(&self) {
        let http = reqwest::blocking::Client::builder()
            .timeout(self.opts.timeout)
            .user_agent(USER_AGENT)
            .build()
            .unwrap_or_default();
        let batch_url = format!("{}/v1/batch", self.opts.host);
        loop {
            match self.next_job() {
                Job::Exit => break,
                Job::Flags { body, epoch } => {
                    let url = format!("{}/v1/flags", self.opts.host);
                    self.apply_flags(epoch, &post(&http, &url, &body));
                }
                Job::Farewell(event) => {
                    let payload = batch_payload(Some(&self.api_key), vec![event]);
                    post(&http, &batch_url, &payload);
                    lock(&self.state).sending = false;
                }
                Job::Batch { events, end } => {
                    let payload = batch_payload(Some(&self.api_key), events.clone());
                    self.settle(&events, end, &post(&http, &batch_url, &payload));
                    if lock(&self.state).done {
                        break;
                    }
                }
            }
        }
        lock(&self.state).done = true;
        self.cv.notify_all();
    }

    pub fn spawn(self: &Arc<Self>) {
        let me = Arc::clone(self);
        // Detached: shutdown waits on `done` with a deadline instead of joining a request in flight.
        if let Err(e) = std::thread::Builder::new()
            .name("lucida-device".into())
            .spawn(move || me.run())
        {
            self.opts.report(&format!("no delivery thread: {e}"), &[]);
        }
    }
}

impl DeviceOptions {
    pub(super) fn report(&self, msg: &str, events: &[Value]) {
        if let Some(h) = &self.on_error {
            h.call(msg, events);
        }
    }
}

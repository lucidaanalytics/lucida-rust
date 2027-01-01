//! The public [`DeviceClient`]: consent, identity, capture and shutdown.

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use serde_json::{Map, Value, json};

use super::flags::values;
use super::state::{Data, Session, State, do_not_track, now_ms};
use super::store::Store;
use super::worker::Inner;
use super::{DeviceOptions, Handshake};
use crate::core::{Event, FlagState, Options, Props, lock, wire};
use crate::hooks::apply_before_send;
use crate::snapshot::flag_event_props;

const OS: &str = if cfg!(target_os = "macos") {
    "Mac OS X"
} else if cfg!(target_os = "windows") {
    "Windows"
} else if cfg!(target_os = "linux") {
    "Linux"
} else {
    std::env::consts::OS
};

/// Client-side SDK for one user on one device, consent `opt_in`. Call [`DeviceClient::shutdown`] on quit.
pub struct DeviceClient {
    pub(super) inner: Arc<Inner>,
}

impl DeviceClient {
    /// Restore the stored decision (and, when granted, identity, queue and flags). Writes nothing.
    #[must_use]
    pub fn new(api_key: &str, mut opts: DeviceOptions) -> Self {
        opts.host = opts.host.trim_end_matches('/').into();
        let store = Store::new(opts.app_dir.clone(), opts.encrypt);
        let consent = store.consent();
        let blocked = opts.respect_do_not_track
            && do_not_track(std::env::var("DO_NOT_TRACK").ok().as_deref());
        let data = if consent == Some(true) && !blocked {
            store.load().unwrap_or_default()
        } else {
            Data::default()
        };
        let flags = FlagState::new(Vec::new());
        if !opts.local_flags.is_empty() {
            flags.set_defs(opts.local_flags.clone(), None);
        }
        let inner = Arc::new(Inner {
            api_key: api_key.into(),
            store,
            flags,
            state: Mutex::new(State {
                data,
                consent,
                blocked,
                reload: true,
                ..State::default()
            }),
            cv: Condvar::new(),
            opts,
        });
        if inner.opts.test_sink.is_none() {
            inner.spawn();
        }
        Self { inner }
    }

    /// Queue an event. Dropped without consent; never blocks on the network.
    pub fn capture(&self, event: &str, properties: Props) {
        self.emit(event, properties, Props::new(), Props::new());
    }

    /// `$screen` with `$screen_name`.
    pub fn screen(&self, name: &str, mut properties: Props) {
        properties.insert("$screen_name".into(), name.into());
        self.capture("$screen", properties);
    }

    pub(super) fn emit(&self, name: &str, properties: Props, set: Props, set_once: Props) {
        let i = &self.inner;
        // Built under the lock, hooked outside it: `before_send` may call the client.
        let (event, library) = {
            let mut s = lock(&i.state);
            if !s.granted() || s.closed {
                return;
            }
            (
                self.build(&mut s, name, properties, set, set_once),
                &i.opts.library,
            )
        };
        let mut w = wire(&event);
        w["properties"]["$lib"] = library.0.clone().into();
        w["properties"]["$lib_version"] = library.1.clone().into();
        let hooks = Options {
            before_send: i.opts.before_send.clone(),
            on_error: i.opts.on_error.clone(),
            ..Options::default()
        };
        let Some(w) = apply_before_send(&hooks, w) else {
            return;
        };
        let mut s = lock(&i.state);
        if !s.granted() || s.closed {
            return;
        }
        if let Some(sink) = &i.opts.test_sink {
            sink.push(w);
        } else {
            s.push(w, i.opts.max_queue_size);
            i.cv.notify_all();
        }
    }

    fn build(
        &self,
        s: &mut State,
        name: &str,
        properties: Props,
        set: Props,
        set_once: Props,
    ) -> Event {
        let mut props = self.inner.opts.properties.clone();
        props.insert("$os".into(), OS.into());
        flag_event_props(&values(&self.inner, s), &mut props);
        props.extend(properties);
        props.insert("$session_id".into(), s.data.session.touch(now_ms()).into());
        props.insert(
            "$device_id".into(),
            s.data.identity.device_id.clone().into(),
        );
        props.insert("$consent".into(), categories(true));
        Event {
            properties: props,
            groups: s.data.groups.clone(),
            set,
            set_once,
            ..Event::new(&s.data.identity.distinct_id, name)
        }
    }

    /// Link this device to an account. Sends `$identify` when the id changes or properties are given.
    pub fn identify(&self, account_id: &str, set: Props, set_once: Props) {
        if account_id.is_empty() {
            return;
        }
        let mut props = Props::new();
        let changed = {
            let mut s = lock(&self.inner.state);
            let id = &mut s.data.identity;
            let changed = id.distinct_id != account_id;
            if changed {
                if !id.identified {
                    props.insert("$anon_distinct_id".into(), id.distinct_id.clone().into());
                }
                id.distinct_id = account_id.into();
            }
            id.identified = true;
            if changed {
                s.identity_changed();
            }
            s.dirty = true;
            changed
        };
        if changed || !set.is_empty() || !set_once.is_empty() {
            self.emit("$identify", props, set, set_once);
        }
        self.changed();
    }

    /// Forget the user: fresh anonymous id and session; groups and cached flags are cleared.
    pub fn reset(&self) {
        {
            let mut s = lock(&self.inner.state);
            s.data.identity.reset();
            s.data.session = Session::default();
            s.data.groups = Map::new();
            s.identity_changed();
        }
        self.changed();
    }

    /// Attach the device to a group (`$groupidentify`).
    pub fn group(&self, group_type: &str, key: &str, properties: Props) {
        {
            let mut s = lock(&self.inner.state);
            s.data.groups.insert(group_type.into(), key.into());
            s.reload = true;
            s.dirty = true;
        }
        let props = [
            ("$group_type", Value::from(group_type)),
            ("$group_key", Value::from(key)),
            ("$group_set", Value::Object(properties)),
        ];
        self.capture(
            "$groupidentify",
            props.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
        );
    }

    /// Record consent. The first grant sends `$opt_in` and `$consent_updated`.
    pub fn opt_in(&self) {
        {
            let mut s = lock(&self.inner.state);
            if s.granted() || s.closed {
                return;
            }
            self.save_consent(true);
            s.consent = Some(true);
            s.farewell = None;
            s.reload = true;
            s.dirty = true;
        }
        self.capture("$opt_in", Props::new());
        let mut props = Props::new();
        props.insert("categories".into(), categories(true));
        props.insert("source".into(), "app".into());
        props.insert(
            "version".into(),
            self.inner.opts.policy_version.clone().into(),
        );
        let mut set = Props::new();
        set.insert("$consent".into(), categories(true));
        self.emit("$consent_updated", props, set, Props::new());
        self.inner.cv.notify_all();
        self.changed();
    }

    /// Withdraw consent: the queue, stored identity and cached flags are deleted. An identified
    /// person sends one `$consent_updated` record so destinations stop too; nothing else is sent.
    pub fn opt_out(&self) {
        {
            let mut s = lock(&self.inner.state);
            if s.data.identity.identified && s.granted() && self.inner.opts.test_sink.is_none() {
                s.farewell = Some(self.decline_record(&s));
            }
            self.save_consent(false);
            s.consent = Some(false);
            s.clear_queue();
            s.identity_changed();
            s.dirty = false;
            if let Err(e) = self.inner.store.wipe() {
                self.inner
                    .opts
                    .report(&format!("could not delete stored data: {e}"), &[]);
            }
        }
        self.inner.cv.notify_all();
        self.changed();
    }

    fn save_consent(&self, granted: bool) {
        if let Err(e) = self.inner.store.save_consent(granted) {
            self.inner
                .opts
                .report(&format!("could not store consent: {e}"), &[]);
        }
    }

    fn decline_record(&self, s: &State) -> Value {
        let mut set = Props::new();
        set.insert("$consent_analytics".into(), "denied".into());
        set.insert("$consent_replay".into(), "denied".into());
        wire(&Event {
            set,
            ..Event::new(&s.data.identity.distinct_id, "$consent_updated")
                .property("categories", categories(false))
                .property("source", "app")
                .property("version", self.inner.opts.policy_version.as_str())
                .property("$lib", self.inner.opts.library.0.as_str())
        })
    }

    /// True until the user opted in.
    #[must_use]
    pub fn is_opted_out(&self) -> bool {
        !lock(&self.inner.state).granted()
    }

    #[must_use]
    pub fn distinct_id(&self) -> String {
        lock(&self.inner.state).data.identity.distinct_id.clone()
    }

    /// `None` without consent: ids are not handed to a webview then.
    #[must_use]
    pub fn handshake(&self) -> Option<Handshake> {
        let mut s = lock(&self.inner.state);
        s.granted().then(|| Handshake {
            session_id: s.data.session.touch(now_ms()),
            distinct_id: s.data.identity.distinct_id.clone(),
            identified: s.data.identity.identified,
        })
    }

    fn changed(&self) {
        if let Some(h) = &self.inner.opts.on_change {
            (h.0)(self.handshake());
        }
    }

    /// Store `current` as the running app version and return the one stored before.
    #[must_use]
    pub fn swap_app_version(&self, current: &str) -> Option<String> {
        let mut s = lock(&self.inner.state);
        s.dirty = true;
        let prev = s.data.app_version.replace(current.into());
        self.inner.cv.notify_all();
        prev
    }

    /// Events waiting to be sent.
    #[must_use]
    pub fn pending(&self) -> usize {
        lock(&self.inner.state).data.queue.len()
    }

    /// Pass `false` when the app leaves the foreground: nothing is sent or fetched (also not after
    /// the machine wakes) until `true`. [`DeviceClient::flush`] and `shutdown` still send.
    pub fn set_foreground(&self, foreground: bool) {
        lock(&self.inner.state).held = !foreground;
        self.inner.cv.notify_all();
    }

    /// Start sending now, without waiting.
    pub fn request_flush(&self) {
        lock(&self.inner.state).flush_req = true;
        self.inner.cv.notify_all();
    }

    /// Send what is queued; false when something is still queued after `timeout` or a failed attempt.
    pub fn flush(&self, timeout: Duration) -> bool {
        self.request_flush();
        let s = lock(&self.inner.state);
        let s = self
            .inner
            .cv
            .wait_timeout_while(s, timeout, |s| {
                s.sending || (s.flush_req && !s.data.queue.is_empty())
            })
            .unwrap_or_else(PoisonError::into_inner)
            .0;
        s.data.queue.is_empty()
    }

    /// Stop accepting events, try one send within `timeout`, keep the rest on disk. Idempotent.
    pub fn shutdown(&self, timeout: Duration) {
        let i = &self.inner;
        let mut s = lock(&i.state);
        s.closed = true;
        i.cv.notify_all();
        if i.opts.test_sink.is_none() {
            s =
                i.cv.wait_timeout_while(s, timeout, |s| !s.done)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
        }
        i.persist(&mut s);
    }
}

fn categories(granted: bool) -> Value {
    json!({"analytics": granted, "replay": granted, "marketing": granted})
}

impl Drop for DeviceClient {
    fn drop(&mut self) {
        self.shutdown(Duration::from_secs(2));
    }
}

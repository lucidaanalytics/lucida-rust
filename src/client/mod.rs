//! [`DeviceClient`]: the client-side SDK for desktop apps. One user per device, consent `opt_in`
//! (nothing is queued or written before [`DeviceClient::opt_in`]), a persisted size-capped queue,
//! flags with cached last-known values. Reuses the server crate's encoding, retry and flag evaluation.

mod api;
mod flags;
mod state;
mod store;
#[cfg(test)]
mod tests;
mod worker;

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

pub use api::DeviceClient;

use crate::core::{Options, Props};
use crate::hooks::{BeforeSend, OnError};
use crate::identity::TestSink;

/// Ids a webview adopts so that page and app count as one user and session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handshake {
    pub distinct_id: String,
    pub session_id: String,
    pub identified: bool,
}

type ChangeFn = dyn Fn(Option<Handshake>) + Send + Sync;

/// Called after identify, reset, opt in and opt out (`None`: opted out).
#[derive(Clone)]
pub struct ChangeHook(Arc<ChangeFn>);

impl ChangeHook {
    pub fn new(f: impl Fn(Option<Handshake>) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }
}

impl fmt::Debug for ChangeHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChangeHook(..)")
    }
}

/// [`DeviceClient`] options; `DeviceOptions::default()` picks the documented defaults.
/// There is no secret key: a desktop binary must never carry one.
#[derive(Debug, Clone)]
pub struct DeviceOptions {
    pub host: String,
    /// Directory for the consent decision, identity and queue. `None`: memory only.
    pub app_dir: Option<PathBuf>,
    /// Encrypt the stored identity and queue with a key kept in the OS keystore (plain file when
    /// the keystore is unavailable). Default true.
    pub encrypt: bool,
    /// `$lib` / `$lib_version`.
    pub library: (String, String),
    /// Added to every event and to flag person properties (e.g. `$app_version`).
    pub properties: Props,
    pub flush_at: usize,
    pub flush_interval: Duration,
    /// Oldest events are dropped beyond this.
    pub max_queue_size: usize,
    pub timeout: Duration,
    /// Flag definitions shipped with the app, evaluated on the device.
    pub local_flags: Vec<Value>,
    /// `version` of `$consent_updated`: your consent text's version.
    pub policy_version: String,
    /// Treat the `DO_NOT_TRACK` environment variable (`1` or `true`) as no consent. Default true.
    pub respect_do_not_track: bool,
    /// Edit or drop (`None`) each event before it is queued.
    pub before_send: Option<BeforeSend>,
    /// Storage and delivery failures. It may run while the client is locked: do not call the client from it.
    pub on_error: Option<OnError>,
    /// Test mode: events land in this sink; no network, no thread.
    pub test_sink: Option<TestSink>,
    pub on_change: Option<ChangeHook>,
}

impl Default for DeviceOptions {
    fn default() -> Self {
        let o = Options::default();
        Self {
            host: o.host,
            app_dir: None,
            encrypt: true,
            library: ("lucida-rust-client".into(), crate::core::VERSION.into()),
            properties: Props::new(),
            flush_at: o.flush_at,
            flush_interval: o.flush_interval,
            max_queue_size: o.max_queue_size,
            timeout: o.timeout,
            local_flags: Vec::new(),
            policy_version: "1".into(),
            respect_do_not_track: true,
            before_send: None,
            on_error: None,
            test_sink: None,
            on_change: None,
        }
    }
}

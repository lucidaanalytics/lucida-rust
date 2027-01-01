//! Device flags: server values fetched this run, on-device evaluation, and the cached last response.

use std::collections::HashMap;

use serde_json::Value;

use super::DeviceClient;
use super::state::State;
use super::worker::Inner;
use crate::core::{FlagOptions, Resolved, exposure_events, lock, parse_remote, remote_body};
use crate::eval::FlagValue;

fn options(inner: &Inner, s: &State) -> FlagOptions {
    let mut person_properties = inner.opts.properties.clone();
    person_properties.insert("$lib".into(), inner.opts.library.0.clone().into());
    FlagOptions {
        person_properties,
        groups: s.data.groups.clone(),
        anon_distinct_id: s.data.identity.prior_anon(),
        ..FlagOptions::default()
    }
}

/// The `/v1/flags` body, or `None` when every local definition is decidable on the device.
pub(super) fn request_body(inner: &Inner, s: &State) -> Option<Value> {
    let id = &s.data.identity.distinct_id;
    let o = options(inner, s);
    inner
        .flags
        .local_all(id, &o)
        .1
        .then(|| remote_body(&inner.api_key, id, &o, None))
}

/// Server values of this run win; before them, on-device results win over the cache.
fn resolved(inner: &Inner, s: &State) -> HashMap<String, Resolved> {
    let id = &s.data.identity.distinct_id;
    let local = inner.flags.local_all(id, &options(inner, s)).0;
    if let Some(fetched) = &s.fetched {
        let mut all = local;
        all.extend(fetched.clone());
        all
    } else {
        let mut all = parse_remote(&s.data.flags);
        all.extend(local);
        all
    }
}

pub(super) fn values(inner: &Inner, s: &State) -> HashMap<String, FlagValue> {
    resolved(inner, s)
        .into_iter()
        .map(|(k, r)| (k, r.value))
        .collect()
}

impl DeviceClient {
    /// The flag's value; the first read of each value reports `$feature_flag_called` and `$exposure`.
    #[must_use]
    pub fn get_feature_flag(&self, key: &str) -> Option<FlagValue> {
        let (r, id, first) = {
            let mut s = lock(&self.inner.state);
            let r = resolved(&self.inner, &s).remove(key)?;
            let id = s.data.identity.distinct_id.clone();
            let seen = format!("{id}\0{key}\0{}", r.value.to_json());
            let first = s.granted() && s.seen.insert(seen, 1000);
            (r, id, first)
        };
        if first {
            for e in exposure_events(&id, key, &r) {
                self.emit(&e.event, e.properties, e.set, e.set_once);
            }
        }
        Some(r.value)
    }

    #[must_use]
    pub fn is_feature_enabled(&self, key: &str) -> bool {
        self.get_feature_flag(key).is_some_and(|v| v.is_on())
    }

    /// Payload of the flag's value; never reports an exposure.
    #[must_use]
    pub fn get_feature_flag_payload(&self, key: &str) -> Option<Value> {
        resolved(&self.inner, &lock(&self.inner.state))
            .remove(key)?
            .payload
    }

    /// Every known value; never reports an exposure.
    #[must_use]
    pub fn get_all_flags(&self) -> HashMap<String, FlagValue> {
        values(&self.inner, &lock(&self.inner.state))
    }

    /// Fetch flags again in the background (no request before consent).
    pub fn reload_flags(&self) {
        lock(&self.inner.state).reload = true;
        self.inner.cv.notify_all();
    }
}

# lucida (Rust)

Server SDK for Lucida: batched capture, local feature-flag evaluation and historical import. Name a distinct id per
event, or run inside `with_context` and use `Event::in_context`.

## Install

**Source install until the registry release** (the package is not on its registry yet):

```sh
cargo add lucida-analytics --git https://github.com/lucidaanalytics/lucida-rust
```

The library is imported as `lucida`.


```rust
use lucida::{Client, Event, FlagOptions, Options};

let lc = Client::new("lc_pk_...", Options { secret_key: Some("lc_sk_...".into()), ..Options::default() });
lc.capture(&Event::new("u1", "purchase").property("total", 12).group("company", "acme"));
lc.identify("u1", props, Default::default());
if lc.is_feature_enabled("new-checkout", "u1", &FlagOptions::default()) == Some(true) { /* ... */ }
lc.shutdown(); // flushes and stops the background threads
```

Features: `blocking` (default, `Client` on threads) and `tokio` (`AsyncClient`, same surface, flag reads are async).

## Behaviour

- `capture` never blocks on the network; a background thread flushes at `flush_at` (20) events or `flush_interval` (5 s).
- Bodies over 1 KB are gzipped and sent with `?compression=gzip`.
- Retry (network error, 408, 429, 5xx) with jittered exponential backoff honouring `Retry-After`; after `max_retries` (5)
  the batch is dropped. The queue is bounded (`max_queue_size`, 1000): the oldest events are dropped; `dropped_events()` counts both.
- `flush`, `shutdown`, `Options::disabled`, `Options::debug`.
- `import_events`: `POST /v1/s2s/batch` with the secret key, timestamps preserved, chunks of 1000.

## Context, personless events and hooks

```rust
use lucida::{with_context, RequestContext, Event, BeforeSend, OnError, Options};

with_context(RequestContext::new().distinct_id("u1").session_id("s1").property("svc", "api"), || {
    lc.capture(&Event::in_context("purchase")); // id, $session_id and properties come from the context
});
// async: lucida::with_context_async(ctx, false, async { ... }).await  (feature `tokio`, task-local)
```

`with_context` (thread-local) nests: the child inherits unless `with_fresh_context`; the outer context is restored on exit.
Explicit event fields always win. `read_tracing_headers(|name| ..)` reads the browser SDK's `X-Lucida-Distinct-Id` /
`X-Lucida-Session-Id` (control chars stripped, trimmed, 1000 chars; client-controlled, never use for auth).

- `Event::new_anon("name")`: personless (`$process_person_profile: false`, random UUIDv7 distinct id, `set` dropped).
- `Options::before_send` (`BeforeSend::new(|json| Some(json))`; `None` drops; a panic keeps the original),
  `Options::on_error` (`OnError::new(|msg, events| ..)` when a batch is dropped or an event has no distinct id),
  `max_batch_size` (per request, separate from `flush_at`), `flag_timeout`, `disable_geoip` (+ `Event::geoip_disabled`,
  sends `$geoip_disable: true`).
- `init_global("lc_pk_...", Options::default())` once, then `global()` anywhere (blocking client; call
  `global().map(Client::shutdown)` before exit).
- `get_remote_config_payload(key)` (secret key) reads a remote-config flag's payload, decrypted if stored encrypted.
- No `log`/`tracing` dependency exists in this crate, so logging stays on `Options::debug` (stderr).

## Flags

With a `secret_key` the client polls `GET /v1/flags/definitions` (ETag, every `flag_poll_interval` = 30 s) and evaluates
locally; `wait_ready` blocks for the first attempt, `reload_feature_flags` forces one. `evaluate_all` and `hash01` are
exported for direct use. Flags that need the server (cohort filters) report `REQUIRES_SERVER`.
It also follows `GET /v1/flags/stream` (`flag_stream`, default on) and reloads on each `definitions` push; it
reconnects with backoff and the interval poll only reloads while the stream is down.

`Options::fallbacks` (`HashMap<String, FlagValue>`) is served, with reason `fallback` and no exposure, when a flag read
fails (network, no definitions, quota) or the flag is unknown. `get_feature_flag_details` (both clients) returns a
`FlagDetails` with `value`, `payload`, `variant`, `reason`, `condition_index`, `request_id` and `locally_evaluated`.

## Tests

`make sdk-rust`. Flag evaluation is pinned by the shared vectors in `testdata/flags`.

## Desktop client (feature `client`)

`DeviceClient` is the client-side SDK for desktop apps: one user per device, public key only. Tauri apps use
[`tauri-plugin-lucida`](../tauri-plugin-lucida), which wraps it.

```toml
lucida-analytics = { version = "0.1", default-features = false, features = ["client"] }
```

```rust
use std::time::Duration;
use lucida::{DeviceClient, DeviceOptions, Props};

let lc = DeviceClient::new("lc_pk_...", DeviceOptions { app_dir: Some(dir), ..DeviceOptions::default() });
// consent: nothing is queued or written until this
lc.opt_in();
lc.identify("account-42", Props::new(), Props::new());
lc.capture("export_finished", Props::new());
lc.shutdown(Duration::from_secs(2)); // on quit: one send attempt, the rest stays on disk
```

- Consent is `opt_in`. Events captured before `opt_in` are dropped, not buffered. The decision is remembered.
- `opt_out` deletes the queue, stored identity and cached flags; add `reset` to rotate the anonymous id in this run.
  An identified person sends one `$consent_updated` (denied) record and nothing else.
- Stored in `app_dir`: `consent` (plain) and `data` (identity, queue, cached flags), AES-256-GCM with a key in the OS
  keystore (`keyring`; service `lucida-analytics`). Without a keystore the file is plain, readable by the owner only.
  If an encrypted file exists and the keystore is unavailable, it is left untouched and the run stays in memory.
- The queue holds `max_queue_size` events (1000, oldest dropped). Offline and 429/5xx keep it and back off; other
  statuses drop the batch.
- Flags: on-device evaluation of `local_flags`, then `POST /v1/flags`; last values are cached for the next start.
- `before_send`, `on_error`, and `test_sink` (nothing is sent) work as on the server client.
- Call `identify` after `opt_in`: an earlier call is remembered but its `$identify` (the anonymous link) is not sent.

---

This repository is a read-only mirror of the Lucida monorepo (synced by a script, never edited by hand); releases and provenance attestations are built here by GitHub Actions. Issues are welcome, changes land upstream.

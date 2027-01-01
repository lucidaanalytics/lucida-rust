//! Files in the app-data directory: `consent` (the decision, plain) and `data` (identity and queue,
//! AES-256-GCM with a key held by the OS keystore). The keystore is not touched before the first
//! read or write of `data`, so nothing is created before consent.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use aes_gcm::aead::{Aead, OsRng};
use aes_gcm::{AeadCore, Aes256Gcm, KeyInit, Nonce};

use super::state::Data;

const PLAIN: u8 = b'P';
const SEALED: u8 = b'E';
const NONCE_LEN: usize = 12;

pub(super) struct Store {
    dir: Option<PathBuf>,
    encrypt: bool,
    key: OnceLock<Option<Vec<u8>>>,
    /// `data` is encrypted and the keystore gave no key this run: leave the file alone.
    locked: OnceLock<()>,
}

/// The stored 32-byte key, created on first use; `None` when the keystore is unavailable.
fn keystore_key(account: &str) -> Option<Vec<u8>> {
    let entry = keyring::Entry::new("lucida-analytics", account).ok()?;
    match entry.get_secret() {
        Ok(k) if k.len() == 32 => Some(k),
        Ok(_) | Err(keyring::Error::NoEntry) => {
            let k = Aes256Gcm::generate_key(OsRng).to_vec();
            entry.set_secret(&k).ok()?;
            Some(k)
        }
        Err(_) => None,
    }
}

pub(super) fn seal(key: Option<&[u8]>, plain: &[u8]) -> Vec<u8> {
    if let Some(c) = key.and_then(|k| Aes256Gcm::new_from_slice(k).ok()) {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        if let Ok(sealed) = c.encrypt(&nonce, plain) {
            return [&[SEALED][..], &nonce, &sealed].concat();
        }
    }
    [&[PLAIN][..], plain].concat()
}

pub(super) fn open(key: Option<&[u8]>, file: &[u8]) -> Option<Vec<u8>> {
    let (&tag, rest) = file.split_first()?;
    if tag == PLAIN {
        return Some(rest.to_vec());
    }
    if tag != SEALED || rest.len() < NONCE_LEN {
        return None;
    }
    let (nonce, sealed) = rest.split_at(NONCE_LEN);
    let c = Aes256Gcm::new_from_slice(key?).ok()?;
    c.decrypt(Nonce::from_slice(nonce), sealed).ok()
}

/// Atomic replace, readable by the owner only.
fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("tmp");
    let mut o = fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    let mut f = o.open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(tmp, path)
}

impl Store {
    pub fn new(dir: Option<PathBuf>, encrypt: bool) -> Self {
        Self {
            dir,
            encrypt,
            key: OnceLock::new(),
            locked: OnceLock::new(),
        }
    }

    fn path(&self, name: &str) -> Option<PathBuf> {
        self.dir.as_ref().map(|d| d.join(name))
    }

    fn key(&self) -> Option<&[u8]> {
        self.key
            .get_or_init(|| {
                let dir = self.dir.as_ref()?;
                self.encrypt
                    .then(|| keystore_key(&dir.to_string_lossy()))
                    .flatten()
            })
            .as_deref()
    }

    pub fn consent(&self) -> Option<bool> {
        match fs::read_to_string(self.path("consent")?).ok()?.trim() {
            "granted" => Some(true),
            "denied" => Some(false),
            _ => None,
        }
    }

    pub fn save_consent(&self, granted: bool) -> io::Result<()> {
        let v: &[u8] = if granted { b"granted" } else { b"denied" };
        self.path("consent")
            .map_or(Ok(()), |p| write_private(&p, v))
    }

    pub fn load(&self) -> Option<Data> {
        let file = fs::read(self.path("data")?).ok()?;
        let key = self.key();
        if file.first() == Some(&SEALED) && key.is_none() {
            let _ = self.locked.set(());
        }
        serde_json::from_slice(&open(key, &file)?).ok()
    }

    pub fn save(&self, data: &Data) -> io::Result<()> {
        let Some(path) = self.path("data") else {
            return Ok(());
        };
        if self.locked.get().is_some() {
            return Ok(());
        }
        write_private(&path, &seal(self.key(), &serde_json::to_vec(data)?))
    }

    pub fn wipe(&self) -> io::Result<()> {
        match self.path("data").map(fs::remove_file) {
            Some(Err(e)) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }
}

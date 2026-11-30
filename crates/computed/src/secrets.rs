//! Named secrets: write-only through the API, one 0600 JSON file each. Every key has its own
//! namespace, `<config>/secrets/k-<hash of its fingerprint>/<name>.json`, which only that key
//! can use, replace or delete (owners included); it can share one with another key through that
//! key's access policy. The daemon's own logins (the registry) live in `daemon/`, which no job
//! can use. Values only leave the daemon as a job's `.secrets.env` or a daemon-side login.

use crate::error::ApiError;
use crate::model::valid_env_name;
use crate::store::Store;
use crate::transport::shell_quote;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;

/// The namespace of the daemon's own logins.
pub const DAEMON: &str = "daemon";

pub struct Secrets {
    dir: PathBuf,
}

/// One secret: whose it is (a key fingerprint, or [`DAEMON`]) and its name.
#[derive(Serialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SecretRef {
    pub key: String,
    pub name: String,
}

/// Also reads the bare names that policies stored before secrets had owners; those get an
/// empty `key`, which matches nothing until the startup migration fills it in.
impl<'de> Deserialize<'de> for SecretRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Name(String),
            Ref {
                key: String,
                name: String,
            },
        }
        Ok(match Raw::deserialize(d)? {
            Raw::Name(name) => SecretRef { key: String::new(), name },
            Raw::Ref { key, name } => SecretRef { key, name },
        })
    }
}

#[derive(Serialize, Deserialize)]
struct SecretFile {
    env: BTreeMap<String, String>,
    updated_at: DateTime<Utc>,
}

#[derive(Serialize)]
pub struct SecretInfo {
    pub name: String,
    pub keys: Vec<String>,
    pub updated_at: DateTime<Utc>,
}

pub fn valid_name(name: &str) -> bool {
    let mut c = name.chars();
    matches!(c.next(), Some(f) if f.is_ascii_lowercase() || f.is_ascii_digit())
        && name.len() <= 64
        && c.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-')
}

impl Secrets {
    pub fn new(dir: PathBuf) -> Secrets {
        Secrets { dir }
    }

    /// The folder of `key`'s secrets (named by a hash: fingerprints hold `/` and `+`).
    fn key_dir(&self, key: &str) -> Option<PathBuf> {
        if key.is_empty() {
            return None;
        }
        Some(if key == DAEMON { self.dir.join(DAEMON) } else { self.dir.join(format!("k-{}", &hex::encode(Sha256::digest(key))[..32])) })
    }

    fn path(&self, key: &str, name: &str) -> Option<PathBuf> {
        if !valid_name(name) {
            return None;
        }
        Some(self.key_dir(key)?.join(format!("{name}.json")))
    }

    pub fn put(&self, key: &str, name: &str, env: BTreeMap<String, String>) -> Result<(), ApiError> {
        if !valid_name(name) {
            return Err(ApiError::bad_request(
                format!("secret name {name:?} is invalid"),
                "use lowercase letters, digits, _ and -, up to 64 characters",
            ));
        }
        if env.is_empty() {
            return Err(ApiError::bad_request("`env` is empty", "give at least one KEY: value"));
        }
        for k in env.keys() {
            if !valid_env_name(k) {
                return Err(ApiError::bad_request(format!("{k:?} is not a valid variable name"), ""));
            }
        }
        let dir = self.key_dir(key).context("a secret needs an owner key")?;
        self.write(&dir, name, &SecretFile { env, updated_at: Utc::now() })?;
        Ok(())
    }

    fn write(&self, dir: &std::path::Path, name: &str, file: &SecretFile) -> Result<()> {
        for d in [&self.dir, &dir.to_path_buf()] {
            std::fs::create_dir_all(d)?;
            std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700))?;
        }
        let tmp = dir.join(format!(".{name}.tmp"));
        let data = serde_json::to_vec(file)?;
        let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
        f.write_all(&data)?;
        f.sync_all()?;
        std::fs::rename(&tmp, dir.join(format!("{name}.json")))?;
        Ok(())
    }

    pub fn exists(&self, key: &str, name: &str) -> bool {
        self.path(key, name).is_some_and(|p| p.exists())
    }

    fn read(&self, key: &str, name: &str) -> Result<Option<SecretFile>> {
        let Some(p) = self.path(key, name) else { return Ok(None) };
        if !p.exists() {
            return Ok(None);
        }
        let data = std::fs::read(&p).with_context(|| format!("reading secret {name}"))?;
        Ok(Some(serde_json::from_slice(&data)?))
    }

    /// `key`'s own secrets.
    pub fn list(&self, key: &str) -> Result<Vec<SecretInfo>> {
        let mut out = Vec::new();
        let Some(dir) = self.key_dir(key) else { return Ok(out) };
        let Ok(entries) = std::fs::read_dir(&dir) else { return Ok(out) };
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            let Some(name) = name.strip_suffix(".json") else { continue };
            if let Some(f) = self.read(key, name)? {
                out.push(SecretInfo { name: name.to_string(), keys: f.env.keys().cloned().collect(), updated_at: f.updated_at });
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    pub fn delete(&self, key: &str, name: &str) -> Result<bool> {
        let Some(p) = self.path(key, name) else { return Ok(false) };
        match std::fs::remove_file(p) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// The secrets shared with `key` through its access policy that still exist.
    pub fn shared_with(&self, store: &Store, key: &str) -> Result<Vec<SecretRef>> {
        Ok(store.key_policy(key)?.secrets.into_iter().filter(|r| r.key != DAEMON && self.exists(&r.key, &r.name)).collect())
    }

    /// What `name` means in a job or dataset of `key`: its own secret of that name, else one
    /// shared with it. Never another key's secret that wasn't shared.
    pub fn resolve(&self, store: &Store, key: &str, name: &str) -> Result<Option<SecretRef>> {
        if key == DAEMON {
            return Ok(None);
        }
        if self.exists(key, name) {
            return Ok(Some(SecretRef { key: key.to_string(), name: name.to_string() }));
        }
        Ok(self.shared_with(store, key)?.into_iter().find(|r| r.name == name))
    }

    /// Resolves `names` for `key`'s job. Fails when one isn't its own or shared with it (as
    /// missing: whether someone else has one of that name isn't anyone else's business), or
    /// when two set the same variable.
    pub fn check(&self, store: &Store, key: &str, names: &[String]) -> Result<Vec<SecretRef>, ApiError> {
        let mut seen: BTreeMap<String, String> = BTreeMap::new();
        let mut out = Vec::with_capacity(names.len());
        for n in names {
            let r = if valid_name(n) { self.resolve(store, key, n)? } else { None };
            let f = match &r {
                Some(r) => self.read(&r.key, &r.name)?,
                None => None,
            };
            let (Some(r), Some(f)) = (r, f) else {
                return Err(ApiError::new(
                    axum::http::StatusCode::BAD_REQUEST,
                    "secret_missing",
                    format!("you have no secret {n:?}"),
                    "ask the user for the value; they can store it with PUT /v1/secrets/{name}",
                ));
            };
            for k in f.env.keys() {
                if let Some(other) = seen.insert(k.clone(), n.clone()) {
                    return Err(ApiError::bad_request(
                        format!("secrets {other:?} and {n:?} both set {k}"),
                        "use only one of them for this job",
                    ));
                }
            }
            out.push(r);
        }
        Ok(out)
    }

    /// The `.secrets.env` contents for a job, or None when it uses no secrets.
    pub fn env_file(&self, refs: &[SecretRef]) -> Result<Option<String>> {
        if refs.is_empty() {
            return Ok(None);
        }
        let mut lines = Vec::new();
        for r in refs {
            let f = self.read(&r.key, &r.name)?.with_context(|| format!("secret {} disappeared", r.name))?;
            for (k, v) in f.env {
                lines.push(format!("{k}={}", shell_quote(&v)));
            }
        }
        lines.push(String::new());
        Ok(Some(lines.join("\n")))
    }

    /// One value of a secret (for the daemon's own use: registry logins, HF tokens).
    pub fn value(&self, r: &SecretRef, var: &str) -> Result<Option<String>> {
        Ok(self.read(&r.key, &r.name)?.and_then(|f| f.env.get(var).cloned()))
    }

    /// Secret values long enough to redact from logs.
    pub fn values(&self, refs: &[SecretRef]) -> Vec<String> {
        refs.iter()
            .filter_map(|r| self.read(&r.key, &r.name).ok().flatten())
            .flat_map(|f| f.env.into_values())
            .filter(|v| v.len() >= 8)
            .collect()
    }

    /// Moves secrets from before per-key namespaces (`<config>/secrets/<name>.json`) into
    /// their owners' namespaces: the keys that created them, or every owner key for one nobody
    /// claimed; the registry login into [`DAEMON`]. Then points policy shares and Hugging Face
    /// datasets that named them at the right copy. The old files go to `.migrated/` for the
    /// operator to delete. Does nothing once they're gone.
    pub fn migrate(&self, store: &Store, owner_keys: &[String], registry: Option<&str>) -> Result<()> {
        let mut legacy = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for e in entries.flatten() {
                let file = e.file_name().to_string_lossy().to_string();
                if let Some(name) = file.strip_suffix(".json").filter(|n| valid_name(n))
                    && e.path().is_file()
                {
                    legacy.push(name.to_string());
                }
            }
        }
        if legacy.is_empty() {
            return Ok(());
        }
        let mut claimants: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (name, fp) in store.claims("secret")? {
            claimants.entry(name).or_default().push(fp);
        }
        // Where each old secret went.
        let mut homes: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for name in &legacy {
            let data = std::fs::read(self.dir.join(format!("{name}.json")))?;
            let file: SecretFile = serde_json::from_slice(&data).with_context(|| format!("reading old secret {name}"))?;
            let keys = if registry == Some(name.as_str()) {
                vec![DAEMON.to_string()]
            } else {
                claimants.get(name).cloned().filter(|c| !c.is_empty()).unwrap_or_else(|| owner_keys.to_vec())
            };
            for k in &keys {
                if !self.exists(k, name)
                    && let Some(dir) = self.key_dir(k)
                {
                    self.write(&dir, name, &file)?;
                }
            }
            if keys.is_empty() {
                tracing::warn!("secret {name}: nobody created it and there's no owner key to give it to; it stays in .migrated/");
            } else {
                tracing::info!("secret {name}: moved to the namespace of {}", keys.join(", "));
            }
            homes.insert(name.clone(), keys);
        }
        // A share names whose copy it means: the owner key that has one (not the guest itself).
        for (fp, mut policy) in store.key_policies()? {
            if !policy.secrets.iter().any(|r| r.key.is_empty()) {
                continue;
            }
            let mut fixed = Vec::new();
            for r in policy.secrets {
                if !r.key.is_empty() {
                    fixed.push(r);
                    continue;
                }
                let home = homes.get(&r.name).into_iter().flatten().filter(|k| *k != &fp && k.as_str() != DAEMON);
                let mut home: Vec<&String> = home.collect();
                home.sort_by_key(|k| !owner_keys.contains(k));
                match home.first() {
                    Some(k) => fixed.push(SecretRef { key: k.to_string(), name: r.name }),
                    None => tracing::warn!("dropped the share of secret {} with {fp}: no owner key has it", r.name),
                }
            }
            fixed.sort();
            fixed.dedup();
            policy.secrets = fixed;
            store.set_key_policy(&fp, &policy)?;
        }
        // A Hugging Face dataset's token: the copy of the key that registered it, if it has one.
        let mut registrants: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (name, fp) in store.claims("dataset")? {
            registrants.entry(name).or_default().push(fp);
        }
        for d in store.dataset_versions(None)? {
            let mut src = d.source.clone();
            let Some(hf) = src.get_mut("hf").and_then(|v| v.as_object_mut()) else { continue };
            let Some(name) = hf.get("secret").and_then(|v| v.as_str()).map(str::to_string) else { continue };
            if hf.get("secret_key").and_then(|v| v.as_str()).is_some_and(|k| !k.is_empty()) {
                continue;
            }
            let home = homes.get(&name).cloned().unwrap_or_default();
            let by = registrants.get(&d.name).into_iter().flatten().find(|k| home.contains(k));
            if let Some(k) = by.or_else(|| home.iter().find(|k| k.as_str() != DAEMON)) {
                hf.insert("secret_key".into(), k.clone().into());
                store.set_dataset_source(&d.name, &d.version, &src)?;
            }
        }
        let old = self.dir.join(".migrated");
        std::fs::create_dir_all(&old)?;
        std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o700))?;
        for name in &legacy {
            std::fs::rename(self.dir.join(format!("{name}.json")), old.join(format!("{name}.json")))?;
        }
        store.disown_kind("secret")?;
        tracing::warn!(
            "moved {} secrets into per-key namespaces; the old files are in {}: delete them once jobs run",
            legacy.len(),
            old.display()
        );
        Ok(())
    }
}

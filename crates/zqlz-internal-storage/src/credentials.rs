//! Sealing of saved connection secrets.
//!
//! Secret parameter values live in `connections.params_json` as
//! `enc:v1:<base64(nonce || ciphertext+tag)>` (ChaCha20-Poly1305, random nonce
//! per value, one 32-byte master key). Every other parameter stays readable.
//!
//! Where the master key lives depends on the build, see [`decide_key_plan`]:
//! official builds (compiled with `ZQLZ_RELEASE_DATE`) use one OS keychain item;
//! development builds never create keychain items, because an unsigned binary
//! that is rebuilt prompts again on every run. They read the key from the
//! keychain at most once, into `dev-credentials.key`, and only when sealed
//! values already exist on the machine.

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ring::aead::{CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use rusqlite::{Connection, TransactionBehavior, params};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

pub const SEALED_PREFIX: &str = "enc:v1:";

const KEY_LENGTH: usize = 32;
const NONCE_LENGTH: usize = 12;
const TAG_LENGTH: usize = 16;
const KEYCHAIN_SERVICE: &str = "ZQLZ";
const KEYCHAIN_ACCOUNT: &str = "connection-secrets";
const KEY_FILE_NAME: &str = "dev-credentials.key";
const STORE_OVERRIDE_ENV: &str = "ZQLZ_CREDENTIAL_STORE";

/// Same signal `zqlz-license` uses; not shared because this crate sits below it.
const OFFICIAL_BUILD: bool = option_env!("ZQLZ_RELEASE_DATE").is_some();

#[derive(Clone, PartialEq, Eq)]
pub struct MasterKey([u8; KEY_LENGTH]);

impl std::fmt::Debug for MasterKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MasterKey(..)")
    }
}

impl MasterKey {
    pub fn generate() -> Result<Self> {
        let mut bytes = [0u8; KEY_LENGTH];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| anyhow!("the system random generator failed"))?;
        Ok(Self(bytes))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bytes: [u8; KEY_LENGTH] = bytes
            .try_into()
            .map_err(|_| anyhow!("the stored key is {} bytes, not {KEY_LENGTH}", bytes.len()))?;
        Ok(Self(bytes))
    }

    fn aead(&self) -> Result<LessSafeKey> {
        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.0)
            .map_err(|_| anyhow!("the key is not usable"))?;
        Ok(LessSafeKey::new(unbound))
    }
}

pub fn is_sealed(value: &str) -> bool {
    value.starts_with(SEALED_PREFIX)
}

pub fn seal(key: &MasterKey, plaintext: &str) -> Result<String> {
    let mut nonce_bytes = [0u8; NONCE_LENGTH];
    SystemRandom::new()
        .fill(&mut nonce_bytes)
        .map_err(|_| anyhow!("the system random generator failed"))?;
    let mut buffer = plaintext.as_bytes().to_vec();
    key.aead()?
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            ring::aead::Aad::empty(),
            &mut buffer,
        )
        .map_err(|_| anyhow!("sealing failed"))?;
    let mut payload = nonce_bytes.to_vec();
    payload.extend_from_slice(&buffer);
    Ok(format!("{SEALED_PREFIX}{}", BASE64.encode(payload)))
}

pub fn open(key: &MasterKey, sealed: &str) -> Result<String> {
    let encoded = sealed
        .strip_prefix(SEALED_PREFIX)
        .ok_or_else(|| anyhow!("the value is not sealed"))?;
    let payload = BASE64
        .decode(encoded)
        .context("the sealed value is not valid base64")?;
    if payload.len() < NONCE_LENGTH + TAG_LENGTH {
        bail!("the sealed value is too short");
    }
    let (nonce_bytes, ciphertext) = payload.split_at(NONCE_LENGTH);
    let nonce = Nonce::try_assume_unique_for_key(nonce_bytes)
        .map_err(|_| anyhow!("the sealed value has a bad nonce"))?;
    let mut buffer = ciphertext.to_vec();
    let plaintext = key
        .aead()?
        .open_in_place(nonce, ring::aead::Aad::empty(), &mut buffer)
        .map_err(|_| anyhow!("the key does not open this value"))?;
    String::from_utf8(plaintext.to_vec()).context("the opened value is not text")
}

/// The early failure shared by the app's connection manager and the CLI.
pub fn ensure_unlocked(connection_name: &str, params: &HashMap<String, String>) -> Result<()> {
    if params.values().any(|value| is_sealed(value)) {
        bail!("The password for '{connection_name}' is locked in the keychain");
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOverride {
    Keychain,
    File,
}

impl StoreOverride {
    fn from_env() -> Option<Self> {
        match std::env::var(STORE_OVERRIDE_ENV).ok()?.trim() {
            "keychain" => Some(Self::Keychain),
            "file" => Some(Self::File),
            other => {
                tracing::warn!("ignoring {STORE_OVERRIDE_ENV}={other}: expected keychain or file");
                None
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct KeyPlanInputs {
    pub official_build: bool,
    pub store_override: Option<StoreOverride>,
    pub key_file_exists: bool,
    pub sealed_values_present: bool,
    pub keychain_available: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyPlan {
    /// Development build with nothing to protect or open: secrets stay readable.
    Plaintext,
    /// Read the keychain item, creating it when missing.
    Keychain,
    /// Read the keychain item once, copy it to the key file, never create it.
    KeychainIntoFile,
    /// Use the existing key file.
    KeyFile,
    /// Use the key file, creating it when missing.
    KeyFileCreate,
}

/// Which key source applies. Pure so every branch is testable.
pub fn decide_key_plan(inputs: KeyPlanInputs) -> KeyPlan {
    match inputs.store_override {
        Some(StoreOverride::Keychain) if inputs.keychain_available => KeyPlan::Keychain,
        Some(StoreOverride::Keychain) => KeyPlan::KeyFileCreate,
        Some(StoreOverride::File) if inputs.key_file_exists => KeyPlan::KeyFile,
        Some(StoreOverride::File) => KeyPlan::KeyFileCreate,
        None if inputs.official_build && inputs.keychain_available => KeyPlan::Keychain,
        None if inputs.official_build => KeyPlan::KeyFileCreate,
        None if inputs.key_file_exists => KeyPlan::KeyFile,
        None if inputs.sealed_values_present && inputs.keychain_available => {
            KeyPlan::KeychainIntoFile
        }
        None => KeyPlan::Plaintext,
    }
}

/// Everything the vault needs from the machine, replaceable in tests.
pub trait KeyStore: Send + Sync {
    fn keychain_available(&self) -> bool;
    /// `Ok(None)` when the item does not exist.
    fn keychain_read(&self) -> Result<Option<MasterKey>>;
    fn keychain_create(&self) -> Result<MasterKey>;
    fn key_file_path(&self) -> Result<PathBuf>;
}

struct SystemKeyStore;

impl SystemKeyStore {
    fn entry() -> Result<keyring::Entry> {
        keyring::Entry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
            .context("could not open the keychain item")
    }
}

impl KeyStore for SystemKeyStore {
    fn keychain_available(&self) -> bool {
        keyring::Entry::store_status().is_ok()
    }

    fn keychain_read(&self) -> Result<Option<MasterKey>> {
        match Self::entry()?.get_secret() {
            Ok(bytes) => MasterKey::from_bytes(&bytes).map(Some),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(anyhow!(error).context("the keychain refused access")),
        }
    }

    fn keychain_create(&self) -> Result<MasterKey> {
        let key = MasterKey::generate()?;
        Self::entry()?
            .set_secret(&key.0)
            .context("could not store the key in the keychain")?;
        Ok(key)
    }

    fn key_file_path(&self) -> Result<PathBuf> {
        Ok(zqlz_core::paths::config_dir()?.join(KEY_FILE_NAME))
    }
}

fn read_key_file(path: &std::path::Path) -> Result<Option<MasterKey>> {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let bytes = BASE64
                .decode(text.trim())
                .with_context(|| format!("{} is not a valid key file", path.display()))?;
            MasterKey::from_bytes(&bytes).map(Some)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("could not read {}", path.display())),
    }
}

/// Holds an exclusive advisory lock on `<path>.lock` until the returned file is dropped.
fn lock_beside(path: &std::path::Path) -> Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("could not create {}", parent.display()))?;
    }
    let mut lock_path = path.as_os_str().to_owned();
    lock_path.push(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("could not open {}", std::path::Path::new(&lock_path).display()))?;
    file.lock().context("could not lock the key creation")?;
    Ok(file)
}

/// Writes `key` unless another process got there first; returns the key on disk. The
/// key is written to a private name and linked into place, so a loser of the race never
/// reads a half-written file.
fn write_key_file(path: &std::path::Path, key: &MasterKey) -> Result<MasterKey> {
    use std::io::Write as _;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("could not create {}", parent.display()))?;
    }
    let mut temporary_path = path.as_os_str().to_owned();
    temporary_path.push(format!(".{}.tmp", std::process::id()));
    let temporary_path = PathBuf::from(temporary_path);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temporary_path)
        .with_context(|| format!("could not create {}", temporary_path.display()))?;
    writeln!(file, "{}", BASE64.encode(key.0))
        .with_context(|| format!("could not write {}", temporary_path.display()))?;
    drop(file);
    let linked = std::fs::hard_link(&temporary_path, path);
    if let Err(error) = std::fs::remove_file(&temporary_path) {
        tracing::warn!(%error, "could not remove a temporary key file");
    }
    match linked {
        Ok(()) => {
            zqlz_core::paths::restrict_file(path);
            Ok(key.clone())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            read_key_file(path)?.ok_or_else(|| anyhow!("{} vanished", path.display()))
        }
        Err(error) => Err(error).with_context(|| format!("could not create {}", path.display())),
    }
}

/// A failed check counts as "present": the answer decides whether a fresh key may be minted,
/// and minting one over sealed values would orphan them.
pub fn sealed_values_present(database: &Connection) -> bool {
    database
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM connections WHERE params_json LIKE ?1)",
            params![format!("%{SEALED_PREFIX}%")],
            |row| row.get(0),
        )
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "could not check for sealed passwords; assuming some exist");
            true
        })
}

enum Resolution {
    Key(MasterKey),
    Locked(String),
}

pub struct Vault {
    store: Box<dyn KeyStore>,
    official_build: bool,
    store_override: Option<StoreOverride>,
    resolution: Mutex<Option<Resolution>>,
    notices: Mutex<Vec<String>>,
}

impl Vault {
    /// The process-wide vault on the real keychain and config directory.
    pub fn system() -> &'static Vault {
        static VAULT: OnceLock<Vault> = OnceLock::new();
        VAULT.get_or_init(|| {
            Vault::new(
                Box::new(SystemKeyStore),
                OFFICIAL_BUILD,
                StoreOverride::from_env(),
            )
        })
    }

    pub fn new(
        store: Box<dyn KeyStore>,
        official_build: bool,
        store_override: Option<StoreOverride>,
    ) -> Self {
        Self {
            store,
            official_build,
            store_override,
            resolution: Mutex::new(None),
            notices: Mutex::new(Vec::new()),
        }
    }

    /// Messages the UI should show once, e.g. "Saved passwords are locked: ...".
    pub fn take_notices(&self) -> Vec<String> {
        self.notices
            .lock()
            .map(|mut notices| std::mem::take(&mut *notices))
            .unwrap_or_default()
    }

    fn add_notice(&self, notice: String) {
        if let Ok(mut notices) = self.notices.lock() {
            notices.push(notice);
        }
    }

    /// Whether loading should seal plaintext secrets it finds.
    fn migrates_on_load(&self) -> bool {
        self.official_build || self.store_override.is_some()
    }

    /// The key, or `Ok(None)` when this is a development build with nothing to
    /// open and no key yet. A keychain is read at most once per process.
    fn key(&self, sealed_present: impl FnOnce() -> bool) -> Result<Option<MasterKey>, String> {
        let Ok(mut resolution) = self.resolution.lock() else {
            return Err("the credential state is unavailable".to_string());
        };
        match resolution.as_ref() {
            Some(Resolution::Key(key)) => return Ok(Some(key.clone())),
            Some(Resolution::Locked(reason)) => return Err(reason.clone()),
            None => {}
        }

        let sealed_present = sealed_present();
        let path = self.store.key_file_path();
        let key_file_exists = path.as_ref().is_ok_and(|path| path.exists());
        // Starting the keychain backend is skipped when no branch could use it.
        let keychain_needed = self.migrates_on_load() || (sealed_present && !key_file_exists);
        let plan = decide_key_plan(KeyPlanInputs {
            official_build: self.official_build,
            store_override: self.store_override,
            key_file_exists,
            sealed_values_present: sealed_present,
            keychain_available: keychain_needed && self.store.keychain_available(),
        });
        // A fresh key could never open the values already sealed, and the old key file would
        // later overwrite it.
        let plan = if plan == KeyPlan::KeyFileCreate && sealed_present && !key_file_exists {
            KeyPlan::KeyFile
        } else {
            plan
        };
        if plan == KeyPlan::Plaintext {
            if !sealed_present {
                return Ok(None);
            }
            let reason = "no key file and no keychain are available".to_string();
            self.add_notice(format!("Saved passwords are locked: {reason}"));
            *resolution = Some(Resolution::Locked(reason.clone()));
            return Err(reason);
        }

        match self.obtain(plan, path, sealed_present) {
            Ok(key) => {
                *resolution = Some(Resolution::Key(key.clone()));
                Ok(Some(key))
            }
            Err(error) => {
                let reason = format!("{error:#}");
                tracing::warn!(%reason, "saved connection passwords are locked");
                self.add_notice(format!("Saved passwords are locked: {reason}"));
                *resolution = Some(Resolution::Locked(reason.clone()));
                Err(reason)
            }
        }
    }

    fn obtain(
        &self,
        plan: KeyPlan,
        path: Result<PathBuf>,
        sealed_present: bool,
    ) -> Result<MasterKey> {
        match plan {
            KeyPlan::Plaintext => bail!("no key is needed"),
            KeyPlan::Keychain => {
                if let Some(key) = self.store.keychain_read()? {
                    return Ok(key);
                }
                // Two processes starting together must not each mint a key: the second
                // would overwrite the first's, orphaning everything sealed under it. Without
                // the lock there is no safe way to create one.
                let _first_run = match &path {
                    Ok(path) => lock_beside(path)?,
                    Err(error) => bail!("cannot guard the key creation: {error:#}"),
                };
                if let Some(key) = self.store.keychain_read()? {
                    return Ok(key);
                }
                // An earlier file-backed run sealed values under the file's key.
                if let Some(key) = path.as_ref().ok().map(|path| read_key_file(path)).transpose()?.flatten() {
                    return Ok(key);
                }
                if sealed_present {
                    bail!("the keychain has no ZQLZ key");
                }
                // A reachable bus without a secret service reads as "missing" and
                // refuses the write: nothing was sealed under it, so the file is safe.
                match self.store.keychain_create() {
                    Ok(key) => Ok(key),
                    Err(error) => {
                        tracing::warn!(error = %format!("{error:#}"), "could not create the keychain item");
                        self.obtain(KeyPlan::KeyFileCreate, path, sealed_present)
                    }
                }
            }
            KeyPlan::KeychainIntoFile => {
                let key = self
                    .store
                    .keychain_read()?
                    .ok_or_else(|| anyhow!("the keychain has no ZQLZ key"))?;
                write_key_file(&path?, &key)
            }
            KeyPlan::KeyFile => {
                let path = path?;
                read_key_file(&path)?.ok_or_else(|| anyhow!("{} is missing", path.display()))
            }
            KeyPlan::KeyFileCreate => {
                let path = path?;
                if let Some(key) = read_key_file(&path)? {
                    return Ok(key);
                }
                if self.store_override != Some(StoreOverride::File) {
                    tracing::warn!("no keychain is available; storing the key in a file");
                    self.add_notice(
                        "No keychain is available, so saved passwords are stored without keychain protection."
                            .to_string(),
                    );
                }
                write_key_file(&path, &MasterKey::generate()?)
            }
        }
    }

    /// Opens every sealed value in place. Values that cannot be opened stay sealed.
    pub fn unseal_params(&self, params: &mut HashMap<String, String>) {
        if !params.values().any(|value| is_sealed(value)) {
            return;
        }
        let Ok(Some(key)) = self.key(|| true) else {
            return;
        };
        for value in params.values_mut().filter(|value| is_sealed(value)) {
            match open(&key, value) {
                Ok(plaintext) => *value = plaintext,
                Err(error) => {
                    tracing::warn!(%error, "a saved password could not be opened");
                    self.add_notice(format!("Saved passwords are locked: {error}"));
                }
            }
        }
    }

    /// The params as they should be written: secrets sealed when a key is
    /// available, plaintext otherwise (a later official load seals them).
    pub fn seal_params(
        &self,
        database: &Connection,
        secret_keys: &[String],
        params: &HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut sealed = params.clone();
        for secret_key in secret_keys {
            let Some(value) = sealed.get(secret_key).filter(|value| !value.is_empty()) else {
                continue;
            };
            if is_sealed(value) {
                continue;
            }
            let Ok(Some(key)) = self.key(|| sealed_values_present(database)) else {
                break;
            };
            match seal(&key, value) {
                Ok(sealed_value) => {
                    sealed.insert(secret_key.clone(), sealed_value);
                }
                Err(error) => tracing::warn!(%error, "could not seal a password; storing it as is"),
            }
        }
        sealed
    }

    /// Seals plaintext secrets already on disk. All rows change in one
    /// transaction, and a value is only replaced when its sealed form opens back
    /// to the original. Returns how many values were sealed.
    pub fn migrate_plaintext(
        &self,
        database: &mut Connection,
        secret_keys_for: &dyn Fn(&str) -> Vec<String>,
    ) -> Result<usize> {
        if !self.migrates_on_load() || pending_rows(database, secret_keys_for)?.is_empty() {
            return Ok(0);
        }
        let Ok(Some(key)) = self.key(|| sealed_values_present(database)) else {
            return Ok(0);
        };

        let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut sealed_count = 0;
        for (id, mut params, secret_keys) in pending_rows(&transaction, secret_keys_for)? {
            let mut changed = false;
            for secret_key in secret_keys {
                let Some(original) = params.get(&secret_key).cloned() else {
                    continue;
                };
                if original.is_empty() || is_sealed(&original) {
                    continue;
                }
                let verified = seal(&key, &original)
                    .ok()
                    .filter(|sealed| open(&key, sealed).is_ok_and(|opened| opened == original));
                match verified {
                    Some(sealed) => {
                        params.insert(secret_key, sealed);
                        sealed_count += 1;
                        changed = true;
                    }
                    None => tracing::warn!(
                        connection_id = %id,
                        "a password did not verify after sealing; left as it was"
                    ),
                }
            }
            if changed {
                transaction.execute(
                    "UPDATE connections SET params_json = ?1 WHERE id = ?2",
                    params![serde_json::to_string(&params)?, id],
                )?;
            }
        }
        transaction.commit()?;
        Ok(sealed_count)
    }
}

type PendingRow = (String, HashMap<String, String>, Vec<String>);

/// Rows that hold at least one non-empty, unsealed secret.
fn pending_rows(
    database: &Connection,
    secret_keys_for: &dyn Fn(&str) -> Vec<String>,
) -> Result<Vec<PendingRow>> {
    let mut statement = database.prepare("SELECT id, driver, params_json FROM connections")?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter_map(|(id, driver, params_json)| {
            let params: HashMap<String, String> = serde_json::from_str(&params_json).ok()?;
            let secret_keys = secret_keys_for(&driver);
            secret_keys
                .iter()
                .any(|key| {
                    params
                        .get(key)
                        .is_some_and(|value| !value.is_empty() && !is_sealed(value))
                })
                .then_some((id, params, secret_keys))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn fixed_key() -> MasterKey {
        MasterKey([7; KEY_LENGTH])
    }

    struct FakeStore {
        directory: tempfile::TempDir,
        available: bool,
        keychain_item: Mutex<Option<MasterKey>>,
        keychain_reads: AtomicUsize,
        keychain_creates: AtomicUsize,
    }

    impl FakeStore {
        fn new(available: bool, item: Option<MasterKey>) -> Arc<Self> {
            Arc::new(Self {
                directory: tempfile::tempdir().expect("temp dir"),
                available,
                keychain_item: Mutex::new(item),
                keychain_reads: AtomicUsize::new(0),
                keychain_creates: AtomicUsize::new(0),
            })
        }

        fn file(&self) -> PathBuf {
            self.directory.path().join(KEY_FILE_NAME)
        }
    }

    impl KeyStore for Arc<FakeStore> {
        fn keychain_available(&self) -> bool {
            self.available
        }
        fn keychain_read(&self) -> Result<Option<MasterKey>> {
            self.keychain_reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.keychain_item.lock().expect("lock").clone())
        }
        fn keychain_create(&self) -> Result<MasterKey> {
            self.keychain_creates.fetch_add(1, Ordering::SeqCst);
            let key = MasterKey::generate()?;
            *self.keychain_item.lock().expect("lock") = Some(key.clone());
            Ok(key)
        }
        fn key_file_path(&self) -> Result<PathBuf> {
            Ok(self.file())
        }
    }

    fn vault(store: &Arc<FakeStore>, official: bool, over: Option<StoreOverride>) -> Vault {
        Vault::new(Box::new(store.clone()), official, over)
    }

    fn secret_keys(_driver: &str) -> Vec<String> {
        vec!["password".to_string(), "ssh_password".to_string()]
    }

    fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn database_with(rows: &[(&str, HashMap<String, String>)]) -> Connection {
        let database = Connection::open_in_memory().expect("open");
        database
            .execute(
                "CREATE TABLE connections (id TEXT PRIMARY KEY, name TEXT, driver TEXT, params_json TEXT NOT NULL)",
                [],
            )
            .expect("create");
        for (id, params) in rows {
            database
                .execute(
                    "INSERT INTO connections VALUES (?1, 'n', 'postgres', ?2)",
                    params![id, serde_json::to_string(params).expect("json")],
                )
                .expect("insert");
        }
        database
    }

    fn stored(database: &Connection, id: &str) -> HashMap<String, String> {
        let json: String = database
            .query_row(
                "SELECT params_json FROM connections WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )
            .expect("row");
        serde_json::from_str(&json).expect("parse")
    }

    #[test]
    fn official_build_with_missing_keychain_item_reuses_the_key_file() {
        let store = FakeStore::new(true, None);
        write_key_file(&store.file(), &fixed_key()).expect("write");
        let key = vault(&store, true, None)
            .obtain(KeyPlan::Keychain, Ok(store.file()), true)
            .expect("key");
        assert_eq!(key.0, fixed_key().0);
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn official_build_never_mints_a_key_over_sealed_values() {
        let store = FakeStore::new(true, None);
        assert!(
            vault(&store, true, None)
                .obtain(KeyPlan::Keychain, Ok(store.file()), true)
                .is_err()
        );
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
        vault(&store, true, None)
            .obtain(KeyPlan::Keychain, Ok(store.file()), false)
            .expect("fresh install creates a key");
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn an_unreadable_store_counts_as_holding_sealed_values() {
        let database = Connection::open_in_memory().expect("open");
        assert!(sealed_values_present(&database));
        let store = FakeStore::new(true, None);
        let written = vault(&store, true, None).seal_params(
            &database,
            &secret_keys(""),
            &params(&[("password", "pw")]),
        );
        assert_eq!(written["password"], "pw");
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_lock_file_left_by_a_crash_does_not_block_the_next_launch() {
        let store = FakeStore::new(true, None);
        let mut lock_path = store.file().into_os_string();
        lock_path.push(".lock");
        std::fs::write(&lock_path, b"").expect("leftover lock file");
        vault(&store, true, None)
            .obtain(KeyPlan::Keychain, Ok(store.file()), false)
            .expect("the lock is the file's advisory lock, which died with its process");
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn concurrent_first_runs_share_one_keychain_key() {
        let store = FakeStore::new(true, None);
        let keys: Vec<MasterKey> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let store = store.clone();
                    scope.spawn(move || {
                        vault(&store, true, None)
                            .obtain(KeyPlan::Keychain, Ok(store.file()), false)
                            .expect("key")
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("thread"))
                .collect()
        });
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 1);
        assert!(keys.iter().all(|key| *key == keys[0]));
    }

    #[test]
    fn seal_round_trips_and_uses_a_fresh_nonce() {
        let key = fixed_key();
        let first = seal(&key, "hunter2").expect("seal");
        let second = seal(&key, "hunter2").expect("seal");
        assert!(first.starts_with(SEALED_PREFIX));
        assert_ne!(first, second);
        assert_eq!(open(&key, &first).expect("open"), "hunter2");
        assert_eq!(
            open(&key, &seal(&key, "").expect("seal")).expect("open"),
            ""
        );
    }

    #[test]
    fn open_rejects_tampering_wrong_keys_and_garbage() {
        let key = fixed_key();
        let sealed = seal(&key, "hunter2").expect("seal");
        let mut payload = BASE64
            .decode(sealed.strip_prefix(SEALED_PREFIX).expect("prefix"))
            .expect("decode");
        let last = payload.len() - 1;
        payload[last] ^= 1;
        let tampered = format!("{SEALED_PREFIX}{}", BASE64.encode(payload));
        assert!(open(&key, &tampered).is_err());
        assert!(open(&MasterKey([8; KEY_LENGTH]), &sealed).is_err());
        assert!(open(&key, "hunter2").is_err());
        assert!(open(&key, "enc:v1:!!!").is_err());
        assert!(open(&key, "enc:v1:AAAA").is_err());
    }

    #[test]
    fn key_plan_covers_every_branch() {
        use KeyPlan::*;
        use StoreOverride as Over;
        let plan = |official_build, store_override, key_file_exists, sealed, keychain| {
            decide_key_plan(KeyPlanInputs {
                official_build,
                store_override,
                key_file_exists,
                sealed_values_present: sealed,
                keychain_available: keychain,
            })
        };
        // Official builds: keychain when there is one, never the key file then.
        assert_eq!(plan(true, None, false, false, true), Keychain);
        assert_eq!(plan(true, None, true, true, true), Keychain);
        assert_eq!(plan(true, None, false, false, false), KeyFileCreate);
        assert_eq!(plan(true, None, true, true, false), KeyFileCreate);
        // Development builds: plaintext unless a key already exists on the machine.
        assert_eq!(plan(false, None, false, false, true), Plaintext);
        assert_eq!(plan(false, None, false, false, false), Plaintext);
        assert_eq!(plan(false, None, false, true, false), Plaintext);
        assert_eq!(plan(false, None, false, true, true), KeychainIntoFile);
        assert_eq!(plan(false, None, true, false, true), KeyFile);
        assert_eq!(plan(false, None, true, true, true), KeyFile);
        assert_eq!(plan(false, None, true, true, false), KeyFile);
        // Overrides win over the build kind.
        assert_eq!(
            plan(false, Some(Over::Keychain), false, false, true),
            Keychain
        );
        assert_eq!(plan(true, Some(Over::Keychain), true, true, true), Keychain);
        assert_eq!(
            plan(false, Some(Over::Keychain), false, false, false),
            KeyFileCreate
        );
        assert_eq!(
            plan(true, Some(Over::File), false, false, true),
            KeyFileCreate
        );
        assert_eq!(plan(true, Some(Over::File), true, false, true), KeyFile);
        assert_eq!(
            plan(false, Some(Over::File), false, false, false),
            KeyFileCreate
        );
    }

    #[test]
    fn a_missing_key_file_is_never_replaced_while_sealed_values_exist() {
        let sealed = seal(&fixed_key(), "pw").expect("seal");
        let store = FakeStore::new(false, None);
        let vault = vault(&store, false, Some(StoreOverride::File));
        let mut stored = params(&[("password", sealed.as_str())]);

        vault.unseal_params(&mut stored);

        assert_eq!(stored["password"], sealed);
        assert!(!store.file().exists());
        assert_eq!(vault.take_notices().len(), 1);
    }

    #[test]
    fn development_build_without_a_key_keeps_plaintext_and_never_touches_the_keychain() {
        let store = FakeStore::new(true, Some(fixed_key()));
        let vault = vault(&store, false, None);
        let database = database_with(&[]);
        let input = params(&[("host", "db"), ("password", "pw")]);
        let written = vault.seal_params(&database, &secret_keys(""), &input);
        assert_eq!(written, input);
        assert_eq!(store.keychain_reads.load(Ordering::SeqCst), 0);
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
        assert!(!store.file().exists());
    }

    #[test]
    fn development_build_reads_the_keychain_once_then_uses_the_file() {
        let key = fixed_key();
        let store = FakeStore::new(true, Some(key.clone()));
        let sealed = seal(&key, "pw").expect("seal");
        let database = database_with(&[("a", params(&[("password", &sealed)]))]);

        for _ in 0..2 {
            let vault = vault(&store, false, None);
            let mut loaded = params(&[("password", &sealed)]);
            vault.unseal_params(&mut loaded);
            assert_eq!(loaded["password"], "pw");
            let written =
                vault.seal_params(&database, &secret_keys(""), &params(&[("password", "new")]));
            assert!(is_sealed(&written["password"]));
        }
        assert_eq!(store.keychain_reads.load(Ordering::SeqCst), 1);
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
        assert!(store.file().exists());
    }

    #[test]
    fn missing_keychain_item_locks_without_creating_one_in_development() {
        let store = FakeStore::new(true, None);
        let vault = vault(&store, false, None);
        let sealed = seal(&fixed_key(), "pw").expect("seal");
        let mut loaded = params(&[("password", &sealed), ("host", "db")]);
        vault.unseal_params(&mut loaded);
        assert_eq!(loaded["password"], sealed);
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 0);
        assert!(!store.file().exists());
        assert!(vault.take_notices()[0].starts_with("Saved passwords are locked:"));
        assert!(vault.take_notices().is_empty());
    }

    #[test]
    fn locked_values_survive_a_save_unchanged() {
        let store = FakeStore::new(true, None);
        let vault = vault(&store, false, None);
        let sealed = seal(&fixed_key(), "pw").expect("seal");
        let database = database_with(&[("a", params(&[("password", &sealed)]))]);
        let mut loaded = params(&[("password", &sealed), ("ssh_password", "typed")]);
        vault.unseal_params(&mut loaded);
        let written = vault.seal_params(&database, &secret_keys(""), &loaded);
        assert_eq!(written["password"], sealed);
        assert_eq!(written["ssh_password"], "typed");
    }

    #[test]
    fn locked_values_fail_the_open_check_early() {
        let sealed = seal(&fixed_key(), "pw").expect("seal");
        let error = ensure_unlocked("prod", &params(&[("password", &sealed)])).expect_err("locked");
        assert_eq!(
            error.to_string(),
            "The password for 'prod' is locked in the keychain"
        );
        ensure_unlocked("prod", &params(&[("password", "pw")])).expect("plain is fine");
    }

    #[test]
    fn official_build_creates_one_keychain_item() {
        let store = FakeStore::new(true, None);
        let vault = vault(&store, true, None);
        let database = database_with(&[]);
        for password in ["a", "b"] {
            let written = vault.seal_params(
                &database,
                &secret_keys(""),
                &params(&[("password", password)]),
            );
            assert!(is_sealed(&written["password"]));
        }
        assert_eq!(store.keychain_creates.load(Ordering::SeqCst), 1);
        // Read, then re-read under the creation lock.
        assert_eq!(store.keychain_reads.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn official_build_without_a_keychain_falls_back_to_the_file_and_says_so() {
        let store = FakeStore::new(false, None);
        let vault = vault(&store, true, None);
        let written = vault.seal_params(
            &database_with(&[]),
            &secret_keys(""),
            &params(&[("password", "pw")]),
        );
        assert!(is_sealed(&written["password"]));
        assert!(store.file().exists());
        assert!(vault.take_notices()[0].contains("without keychain protection"));
    }

    #[test]
    fn migration_seals_secrets_only_and_is_one_transaction() {
        let store = FakeStore::new(true, None);
        let vault = vault(&store, true, None);
        let mut database = database_with(&[
            (
                "a",
                params(&[("host", "db"), ("password", "pw"), ("ssh_password", "")]),
            ),
            (
                "b",
                params(&[("host", "other"), ("ssh_password", "tunnel")]),
            ),
            ("c", params(&[("host", "none")])),
        ]);
        assert_eq!(
            vault
                .migrate_plaintext(&mut database, &secret_keys)
                .expect("migrate"),
            2
        );

        let key = vault.key(|| true).expect("key").expect("some");
        let a = stored(&database, "a");
        assert_eq!(a["host"], "db");
        assert_eq!(a["ssh_password"], "");
        assert_eq!(open(&key, &a["password"]).expect("open"), "pw");
        assert_eq!(
            open(&key, &stored(&database, "b")["ssh_password"]).expect("open"),
            "tunnel"
        );
        assert_eq!(stored(&database, "c"), params(&[("host", "none")]));
        assert_eq!(
            vault
                .migrate_plaintext(&mut database, &secret_keys)
                .expect("again"),
            0
        );
    }

    #[test]
    fn migration_never_touches_sealed_values_and_is_off_in_development() {
        let key = fixed_key();
        let foreign = seal(&key, "old").expect("seal");
        let rows = [(
            "a",
            params(&[("password", &foreign), ("ssh_password", "plain")]),
        )];

        let store = FakeStore::new(true, None);
        let mut database = database_with(&rows);
        assert_eq!(
            vault(&store, false, None)
                .migrate_plaintext(&mut database, &secret_keys)
                .expect("dev"),
            0
        );
        assert_eq!(stored(&database, "a")["ssh_password"], "plain");

        // No key opens the foreign value, so nothing is minted over it.
        assert_eq!(
            vault(&store, true, None)
                .migrate_plaintext(&mut database, &secret_keys)
                .expect("official"),
            0
        );
        let after = stored(&database, "a");
        assert_eq!(after["password"], foreign);
        assert_eq!(after["ssh_password"], "plain");
    }

    #[test]
    fn migration_leaves_everything_when_the_key_is_unavailable() {
        struct DeniedStore;
        impl KeyStore for DeniedStore {
            fn keychain_available(&self) -> bool {
                true
            }
            fn keychain_read(&self) -> Result<Option<MasterKey>> {
                bail!("the keychain refused access")
            }
            fn keychain_create(&self) -> Result<MasterKey> {
                bail!("no")
            }
            fn key_file_path(&self) -> Result<PathBuf> {
                Ok(PathBuf::from("/nonexistent/zqlz-test/key"))
            }
        }
        let vault = Vault::new(Box::new(DeniedStore), true, None);
        let mut database = database_with(&[("a", params(&[("password", "pw")]))]);
        assert_eq!(
            vault
                .migrate_plaintext(&mut database, &secret_keys)
                .expect("migrate"),
            0
        );
        assert_eq!(stored(&database, "a")["password"], "pw");
        assert!(vault.take_notices()[0].contains("the keychain refused access"));
    }

    /// Touches the real OS keychain item "ZQLZ"/"connection-secrets" and deletes
    /// it again; refuses to run when the item already exists.
    #[test]
    #[ignore = "uses the real OS keychain"]
    fn system_keychain_creates_reads_and_deletes_the_item() {
        let store = SystemKeyStore;
        assert!(store.keychain_available());
        assert!(
            store.keychain_read().expect("probe").is_none(),
            "item already exists"
        );
        let created = store.keychain_create().expect("create");
        let read = store.keychain_read().expect("read").expect("present");
        SystemKeyStore::entry()
            .expect("entry")
            .delete_credential()
            .expect("delete");
        assert_eq!(created, read);
        assert!(store.keychain_read().expect("probe").is_none());
    }

    /// Run on a machine without a usable keychain (headless Linux): saving must
    /// fall back to the key file quickly, with the notice, and never fail.
    #[test]
    #[ignore = "uses the real OS keychain"]
    fn system_without_a_keychain_falls_back_to_the_file_promptly() {
        for (official_build, store_override) in [
            (false, Some(StoreOverride::Keychain)),
            (true, None),
        ] {
            let key_file = SystemKeyStore.key_file_path().expect("key file path");
            std::fs::remove_file(&key_file).ok();
            let vault = Vault::new(Box::new(SystemKeyStore), official_build, store_override);
            let started = std::time::Instant::now();
            let written = vault.seal_params(
                &database_with(&[]),
                &secret_keys(""),
                &params(&[("password", "pw")]),
            );
            eprintln!(
                "official={official_build} override={store_override:?} took {:?} notices={:?}",
                started.elapsed(),
                vault.take_notices()
            );
            assert!(is_sealed(&written["password"]));
            assert!(key_file.exists());
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
        }
    }
}

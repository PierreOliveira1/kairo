//! Kairo encrypted secrets vault: Argon2id + ChaCha20-Poly1305, versioned JSON
//! envelope, `0600` permissions, flock, and memory cleanup on drop.

mod error;

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use argon2::{Algorithm, Argon2, Params, Version};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

pub use error::VaultError;

const VAULT_VERSION: u32 = 2;
const KDF_ARGON2ID: &str = "argon2id";
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 12;
const KEY_LEN: usize = 32;
const MAX_KEY_NAME_LEN: usize = 128;
const ENV_PASSPHRASE: &str = "KAIRO_VAULT_PASSPHRASE";
const ENV_KEY_FILE: &str = "KAIRO_VAULT_KEY_FILE";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VaultEnvelope {
    version: u32,
    kdf: String,
    m_cost: u32,
    t_cost: u32,
    p_cost: u32,
    salt_b64: String,
    nonce_b64: String,
    ciphertext_b64: String,
}

pub struct Vault {
    path: PathBuf,
    passphrase: Zeroizing<String>,
    entries: BTreeMap<String, Zeroizing<String>>,
}

impl Drop for Vault {
    fn drop(&mut self) {
        self.passphrase.zeroize();
        for value in self.entries.values_mut() {
            value.zeroize();
        }
        self.entries.clear();
    }
}

impl Vault {
    pub fn init(path: &Path, passphrase: &str) -> Result<Self, VaultError> {
        if passphrase.is_empty() {
            return Err(VaultError::Crypto(
                "vault passphrase cannot be empty".to_string(),
            ));
        }
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        with_file_lock(path, || {
            if path.exists() {
                return Err(VaultError::AlreadyExists {
                    path: path.to_path_buf(),
                });
            }

            let vault = Self {
                path: path.to_path_buf(),
                passphrase: Zeroizing::new(passphrase.to_string()),
                entries: BTreeMap::new(),
            };
            vault.save()?;
            Ok(vault)
        })
    }

    pub fn open(path: &Path, passphrase: &str) -> Result<Self, VaultError> {
        if passphrase.is_empty() {
            return Err(VaultError::Crypto(
                "vault passphrase cannot be empty".to_string(),
            ));
        }
        if !path.exists() {
            return Err(VaultError::NotFound {
                path: path.to_path_buf(),
            });
        }

        let entries = with_file_lock(path, || load_entries(path, passphrase))?;

        Ok(Self {
            path: path.to_path_buf(),
            passphrase: Zeroizing::new(passphrase.to_string()),
            entries,
        })
    }

    /// Inserts or replaces a secret and rewrites the vault with a fresh salt/nonce.
    ///
    /// Writing reloads the on-disk state under an exclusive lock and applies the
    /// mutation to the latest version (two concurrent `set` calls do not
    /// overwrite each other).
    pub fn set(&mut self, key: &str, value: &str) -> Result<(), VaultError> {
        ensure_valid_key_name(key)?;

        with_file_lock(&self.path, || {
            let mut entries = load_entries(&self.path, self.passphrase.as_str())?;
            entries.insert(key.to_string(), Zeroizing::new(value.to_string()));
            write_entries(&self.path, self.passphrase.as_str(), &entries)?;
            self.entries = entries;
            Ok(())
        })
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(|value| value.as_str())
    }

    pub fn delete(&mut self, key: &str) -> Result<bool, VaultError> {
        ensure_valid_key_name(key)?;

        with_file_lock(&self.path, || {
            let mut entries = load_entries(&self.path, self.passphrase.as_str())?;
            let deleted = entries.remove(key).is_some();
            if deleted {
                write_entries(&self.path, self.passphrase.as_str(), &entries)?;
            }
            self.entries = entries;
            Ok(deleted)
        })
    }

    pub fn list_keys(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    fn save(&self) -> Result<(), VaultError> {
        write_entries(&self.path, self.passphrase.as_str(), &self.entries)
    }
}

/// Reads the passphrase from `KAIRO_VAULT_PASSPHRASE` or from a file pointed to
/// by `KAIRO_VAULT_KEY_FILE` (which must have private permissions).
pub fn resolve_passphrase() -> Result<Zeroizing<String>, VaultError> {
    if let Some(passphrase) = env::var_os(ENV_PASSPHRASE).filter(|value| !value.is_empty()) {
        return Ok(Zeroizing::new(passphrase.to_string_lossy().into_owned()));
    }

    let Some(key_file) = env::var_os(ENV_KEY_FILE).filter(|value| !value.is_empty()) else {
        return Err(VaultError::Crypto(format!(
            "vault passphrase not configured: set {ENV_PASSPHRASE} or {ENV_KEY_FILE}"
        )));
    };

    let path = PathBuf::from(key_file);
    ensure_private_permissions(&path)?;

    let mut contents = Zeroizing::new(fs::read_to_string(&path)?);
    while contents.ends_with('\n') || contents.ends_with('\r') {
        contents.pop();
    }
    if contents.is_empty() {
        return Err(VaultError::Crypto("vault key file is empty".to_string()));
    }

    Ok(contents)
}

fn load_entries(
    path: &Path,
    passphrase: &str,
) -> Result<BTreeMap<String, Zeroizing<String>>, VaultError> {
    ensure_private_permissions(path)?;

    let raw = fs::read(path)?;
    let envelope: VaultEnvelope = serde_json::from_slice(&raw)?;
    if envelope.version != VAULT_VERSION || envelope.kdf != KDF_ARGON2ID {
        return Err(VaultError::Crypto(format!(
            "invalid vault envelope (version={}, kdf='{}')",
            envelope.version, envelope.kdf
        )));
    }

    let salt = decode_field(&envelope.salt_b64, SALT_LEN, "salt")?;
    let nonce_bytes = decode_field(&envelope.nonce_b64, NONCE_LEN, "nonce")?;
    let ciphertext = STANDARD
        .decode(envelope.ciphertext_b64.as_bytes())
        .map_err(|_| VaultError::Crypto("invalid vault ciphertext".to_string()))?;

    let params = Params::new(
        envelope.m_cost,
        envelope.t_cost,
        envelope.p_cost,
        Some(KEY_LEN),
    )
    .map_err(|_| VaultError::DecryptionFailed)?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let key = derive_key(passphrase, &salt, &argon2)?;

    let cipher = ChaCha20Poly1305::new_from_slice(&key[..])
        .map_err(|_| VaultError::Crypto("invalid derived key".to_string()))?;
    let nonce = Nonce::from_exact_iter(nonce_bytes.iter().copied())
        .ok_or_else(|| VaultError::Crypto("invalid vault nonce".to_string()))?;
    let aad = envelope_aad(
        envelope.version,
        &envelope.kdf,
        envelope.m_cost,
        envelope.t_cost,
        envelope.p_cost,
        &envelope.salt_b64,
    );
    let plaintext = cipher
        .decrypt(
            &nonce,
            Payload {
                msg: ciphertext.as_slice(),
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::DecryptionFailed)?;
    let plaintext = Zeroizing::new(plaintext);

    let decoded: BTreeMap<String, String> = serde_json::from_slice(&plaintext)?;
    let mut entries = BTreeMap::new();
    for (key, value) in decoded {
        if !is_valid_key_name(&key) {
            return Err(VaultError::InvalidKeyName { name: key });
        }
        entries.insert(key, Zeroizing::new(value));
    }

    Ok(entries)
}

fn write_entries(
    path: &Path,
    passphrase: &str,
    entries: &BTreeMap<String, Zeroizing<String>>,
) -> Result<(), VaultError> {
    let mut salt = [0u8; SALT_LEN];
    OsRng.fill_bytes(&mut salt);
    let salt_b64 = STANDARD.encode(salt);

    let argon2 = Argon2::default();
    let params = argon2.params();
    let m_cost = params.m_cost();
    let t_cost = params.t_cost();
    let p_cost = params.p_cost();
    let key = derive_key(passphrase, &salt, &argon2)?;

    let borrowed: BTreeMap<&str, &str> = entries
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let mut plaintext = Zeroizing::new(Vec::new());
    serde_json::to_writer(&mut *plaintext, &borrowed)?;

    let cipher = ChaCha20Poly1305::new_from_slice(&key[..])
        .map_err(|_| VaultError::Crypto("invalid derived key".to_string()))?;
    let nonce = ChaCha20Poly1305::generate_nonce(&mut OsRng);
    let aad = envelope_aad(
        VAULT_VERSION,
        KDF_ARGON2ID,
        m_cost,
        t_cost,
        p_cost,
        &salt_b64,
    );
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext.as_slice(),
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::Crypto("failed to encrypt the vault".to_string()))?;
    plaintext.zeroize();

    let envelope = VaultEnvelope {
        version: VAULT_VERSION,
        kdf: KDF_ARGON2ID.to_string(),
        m_cost,
        t_cost,
        p_cost,
        salt_b64,
        nonce_b64: STANDARD.encode(nonce.as_slice()),
        ciphertext_b64: STANDARD.encode(ciphertext),
    };

    write_envelope(path, &envelope)
}

fn envelope_aad(
    version: u32,
    kdf: &str,
    m_cost: u32,
    t_cost: u32,
    p_cost: u32,
    salt_b64: &str,
) -> Vec<u8> {
    format!("kairo-vault:v{version}:{kdf}:m{m_cost}:t{t_cost}:p{p_cost}:salt={salt_b64}")
        .into_bytes()
}

fn derive_key(
    passphrase: &str,
    salt: &[u8],
    argon2: &Argon2,
) -> Result<Zeroizing<[u8; KEY_LEN]>, VaultError> {
    let mut key = Zeroizing::new([0u8; KEY_LEN]);
    argon2
        .hash_password_into(passphrase.as_bytes(), salt, &mut key[..])
        .map_err(|error| VaultError::Crypto(format!("failed to derive key: {error}")))?;
    Ok(key)
}

fn decode_field(raw: &str, expected_len: usize, field: &str) -> Result<Vec<u8>, VaultError> {
    let decoded = STANDARD
        .decode(raw.as_bytes())
        .map_err(|_| VaultError::Crypto(format!("invalid vault {field}")))?;
    if decoded.len() != expected_len {
        return Err(VaultError::Crypto(format!("invalid vault {field} length")));
    }
    Ok(decoded)
}

fn is_valid_key_name(key: &str) -> bool {
    if key.is_empty() || key.len() > MAX_KEY_NAME_LEN {
        return false;
    }

    let mut bytes = key.bytes();
    match bytes.next() {
        Some(first) if first.is_ascii_alphabetic() || first == b'_' => {}
        _ => return false,
    }
    bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn ensure_valid_key_name(key: &str) -> Result<(), VaultError> {
    if is_valid_key_name(key) {
        Ok(())
    } else {
        Err(VaultError::InvalidKeyName {
            name: key.to_string(),
        })
    }
}

fn lock_file_path(path: &Path) -> PathBuf {
    let mut lock_path = path.as_os_str().to_os_string();
    lock_path.push(".lock");
    PathBuf::from(lock_path)
}

fn with_file_lock<T>(
    path: &Path,
    operation: impl FnOnce() -> Result<T, VaultError>,
) -> Result<T, VaultError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        use nix::fcntl::{Flock, FlockArg};

        let lock_path = lock_file_path(path);
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        let _lock = Flock::lock(file, FlockArg::LockExclusive)
            .map_err(|(_file, error)| VaultError::Io(std::io::Error::from(error)))?;

        operation()
    }

    #[cfg(not(unix))]
    {
        operation()
    }
}

#[cfg(unix)]
fn ensure_private_permissions(path: &Path) -> Result<(), VaultError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let metadata = fs::symlink_metadata(path)?;
    let mode = metadata.permissions().mode() & 0o777;
    let file_type = metadata.file_type();
    let current_uid = nix::unistd::Uid::current().as_raw();

    if file_type.is_symlink()
        || !file_type.is_file()
        || mode & 0o077 != 0
        || metadata.uid() != current_uid
    {
        return Err(VaultError::InsecurePermissions {
            path: path.to_path_buf(),
            mode,
        });
    }

    Ok(())
}

#[cfg(not(unix))]
fn ensure_private_permissions(_path: &Path) -> Result<(), VaultError> {
    Ok(())
}

fn write_envelope(path: &Path, envelope: &VaultEnvelope) -> Result<(), VaultError> {
    let serialized = serde_json::to_vec(envelope)?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("vault.enc");
    let temp_path = parent.join(format!(".{file_name}.{}.tmp", random_suffix()));

    let write_result = write_temp_file(&temp_path, &serialized);
    if let Err(error) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }

    if let Err(error) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(VaultError::Io(error));
    }

    Ok(())
}

fn write_temp_file(path: &Path, contents: &[u8]) -> Result<(), VaultError> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    let mut file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(contents)?;
    file.sync_all()?;
    Ok(())
}

fn random_suffix() -> String {
    let mut bytes = [0u8; 8];
    OsRng.fill_bytes(&mut bytes);
    format!("{:016x}", u64::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvCleanup;

    impl Drop for EnvCleanup {
        fn drop(&mut self) {
            env::remove_var(ENV_PASSPHRASE);
            env::remove_var(ENV_KEY_FILE);
        }
    }

    fn temp_vault() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("vault.enc");
        (dir, path)
    }

    fn read_envelope(path: &Path) -> VaultEnvelope {
        let raw = fs::read(path).expect("read vault");
        serde_json::from_slice(&raw).expect("valid envelope")
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set permissions");
    }

    #[test]
    fn vault_round_trips_secrets_and_persists_deletes() {
        let (_dir, path) = temp_vault();
        let mut vault = Vault::init(&path, "strong passphrase").expect("init");
        assert!(vault.list_keys().is_empty());

        vault.set("OPENAI_API_KEY", "sk-test").expect("set");
        vault
            .set("ANTHROPIC_API_KEY", "sk-ant-test")
            .expect("second set");

        assert_eq!(vault.get("OPENAI_API_KEY"), Some("sk-test"));
        assert_eq!(vault.get("MISSING"), None);
        assert_eq!(
            vault.list_keys(),
            vec![
                "ANTHROPIC_API_KEY".to_string(),
                "OPENAI_API_KEY".to_string()
            ]
        );

        let reopened = Vault::open(&path, "strong passphrase").expect("reopen");
        assert_eq!(reopened.get("OPENAI_API_KEY"), Some("sk-test"));
        assert_eq!(reopened.get("ANTHROPIC_API_KEY"), Some("sk-ant-test"));
        drop(reopened);

        assert!(vault.delete("OPENAI_API_KEY").expect("delete"));
        assert!(!vault.delete("OPENAI_API_KEY").expect("repeated delete"));

        let reopened = Vault::open(&path, "strong passphrase").expect("reopen after delete");
        assert_eq!(reopened.get("OPENAI_API_KEY"), None);
        assert_eq!(reopened.list_keys(), vec!["ANTHROPIC_API_KEY".to_string()]);
    }

    #[test]
    fn init_rejects_empty_passphrase_existing_file_and_missing_open_target() {
        let (dir, path) = temp_vault();

        assert!(matches!(Vault::init(&path, ""), Err(VaultError::Crypto(_))));
        Vault::init(&path, "passphrase").expect("init");

        assert!(matches!(
            Vault::init(&path, "passphrase"),
            Err(VaultError::AlreadyExists { .. })
        ));
        assert!(matches!(
            Vault::open(&dir.path().join("missing.enc"), "passphrase"),
            Err(VaultError::NotFound { .. })
        ));
    }

    #[test]
    fn invalid_secret_names_are_rejected() {
        let (_dir, path) = temp_vault();
        let mut vault = Vault::init(&path, "passphrase").expect("init");
        let long_name = "a".repeat(MAX_KEY_NAME_LEN + 1);

        for invalid in ["", "1TOKEN", "A-B", "a b", "a.b", long_name.as_str()] {
            assert!(
                matches!(
                    vault.set(invalid, "value"),
                    Err(VaultError::InvalidKeyName { .. })
                ),
                "key '{invalid}' should be rejected"
            );
            assert!(matches!(
                vault.delete(invalid),
                Err(VaultError::InvalidKeyName { .. })
            ));
        }

        vault.set("_KEY_1", "ok").expect("valid name");
        assert_eq!(vault.get("_KEY_1"), Some("ok"));
    }

    #[test]
    fn vault_file_is_private_and_uses_fresh_salt_and_nonce_each_save() {
        let (_dir, path) = temp_vault();
        let mut vault = Vault::init(&path, "passphrase").expect("init");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path)
                .expect("vault metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);

            let lock_path = lock_file_path(&path);
            let lock_mode = fs::metadata(&lock_path)
                .expect("lock metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(lock_mode, 0o600);
        }

        let first = read_envelope(&path);
        assert_eq!(first.version, VAULT_VERSION);
        vault.set("TOKEN", "value-1").expect("set 1");
        let second = read_envelope(&path);
        assert_ne!(first.nonce_b64, second.nonce_b64);
        assert_ne!(first.salt_b64, second.salt_b64);

        vault.set("TOKEN", "value-2").expect("set 2");
        let third = read_envelope(&path);
        assert_ne!(second.nonce_b64, third.nonce_b64);
        assert_ne!(second.salt_b64, third.salt_b64);
    }

    #[test]
    fn wrong_passphrase_and_tampered_ciphertext_fail_to_decrypt() {
        let (_dir, path) = temp_vault();
        let mut vault = Vault::init(&path, "passphrase").expect("init");
        vault.set("TOKEN", "value").expect("set");
        drop(vault);

        assert!(matches!(
            Vault::open(&path, "wrong passphrase"),
            Err(VaultError::DecryptionFailed)
        ));

        let mut envelope = read_envelope(&path);
        let mut ciphertext = STANDARD
            .decode(envelope.ciphertext_b64.as_bytes())
            .expect("ciphertext base64");
        if let Some(first) = ciphertext.first_mut() {
            *first ^= 0x01;
        }
        envelope.ciphertext_b64 = STANDARD.encode(ciphertext);
        fs::write(
            &path,
            serde_json::to_vec(&envelope).expect("serialize envelope"),
        )
        .expect("write tampered envelope");

        assert!(matches!(
            Vault::open(&path, "passphrase"),
            Err(VaultError::DecryptionFailed)
        ));
    }

    #[test]
    fn envelope_metadata_is_authenticated_as_aad() {
        let (_dir, path) = temp_vault();
        let mut vault = Vault::init(&path, "passphrase").expect("init");
        vault.set("TOKEN", "value").expect("set");
        drop(vault);

        let mut envelope = read_envelope(&path);
        assert_eq!(envelope.version, 2);
        envelope.m_cost = envelope.m_cost.saturating_add(1);
        fs::write(
            &path,
            serde_json::to_vec(&envelope).expect("serialize envelope"),
        )
        .expect("write tampered envelope");

        assert!(matches!(
            Vault::open(&path, "passphrase"),
            Err(VaultError::DecryptionFailed)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn vault_open_rejects_group_or_other_permissions() {
        let (_dir, path) = temp_vault();
        Vault::init(&path, "passphrase").expect("init");
        set_mode(&path, 0o644);

        assert!(matches!(
            Vault::open(&path, "passphrase"),
            Err(VaultError::InsecurePermissions { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn vault_open_rejects_symlinks() {
        use std::os::unix::fs::symlink;

        let (dir, path) = temp_vault();
        Vault::init(&path, "passphrase").expect("init");
        let link = dir.path().join("link.enc");
        symlink(&path, &link).expect("create symlink to the vault");

        assert!(matches!(
            Vault::open(&link, "passphrase"),
            Err(VaultError::InsecurePermissions { .. })
        ));
    }

    #[test]
    fn resolve_passphrase_prefers_env_and_falls_back_to_key_file() {
        let _guard = ENV_LOCK.lock().expect("environment lock");
        let _cleanup = EnvCleanup;
        env::remove_var(ENV_PASSPHRASE);
        env::remove_var(ENV_KEY_FILE);

        assert!(matches!(resolve_passphrase(), Err(VaultError::Crypto(_))));

        env::set_var(ENV_PASSPHRASE, "from-env");
        assert_eq!(
            resolve_passphrase()
                .expect("passphrase from the environment")
                .as_str(),
            "from-env"
        );

        env::remove_var(ENV_PASSPHRASE);
        let dir = tempfile::tempdir().expect("tempdir");
        let key_file = dir.path().join("vault.key");
        fs::write(&key_file, "from-file\n").expect("write key");
        #[cfg(unix)]
        set_mode(&key_file, 0o600);
        env::set_var(ENV_KEY_FILE, &key_file);

        assert_eq!(
            resolve_passphrase()
                .expect("passphrase from the file")
                .as_str(),
            "from-file"
        );
    }

    #[cfg(unix)]
    #[test]
    fn resolve_passphrase_rejects_world_readable_key_file() {
        let _guard = ENV_LOCK.lock().expect("environment lock");
        let _cleanup = EnvCleanup;
        env::remove_var(ENV_PASSPHRASE);

        let dir = tempfile::tempdir().expect("tempdir");
        let key_file = dir.path().join("vault.key");
        fs::write(&key_file, "secret\n").expect("write key");
        set_mode(&key_file, 0o644);
        env::set_var(ENV_KEY_FILE, &key_file);

        assert!(matches!(
            resolve_passphrase(),
            Err(VaultError::InsecurePermissions { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn resolve_passphrase_rejects_symlinked_key_file() {
        use std::os::unix::fs::symlink;

        let _guard = ENV_LOCK.lock().expect("environment lock");
        let _cleanup = EnvCleanup;
        env::remove_var(ENV_PASSPHRASE);

        let dir = tempfile::tempdir().expect("tempdir");
        let key_file = dir.path().join("vault.key");
        fs::write(&key_file, "secret\n").expect("write key");
        set_mode(&key_file, 0o600);
        let link = dir.path().join("vault-link.key");
        symlink(&key_file, &link).expect("create key symlink");
        env::set_var(ENV_KEY_FILE, &link);

        assert!(matches!(
            resolve_passphrase(),
            Err(VaultError::InsecurePermissions { .. })
        ));
    }
}

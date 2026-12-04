use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher, PasswordVerifier};
use argon2::Argon2;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::Rng;
use sha2::{Digest, Sha256};

pub fn sha256_bytes(input: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(input);
    hasher.finalize().to_vec()
}

pub fn generate_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn hash_secret(secret: &str) -> Result<String, String> {
    Argon2::default()
        .hash_password(secret.as_bytes())
        .map(|h| h.to_string())
        .map_err(|e| format!("argon2 hash failed: {e}"))
}

pub fn verify_secret(secret: &str, hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(secret.as_bytes(), &parsed)
        .is_ok()
}

/// Derive an unforgeable cookie token for a password-protected shared link bound to both the
/// server-side salted Argon2 `password_hash` (never exposed to clients) and the link key bytes.
/// Changing the link password immediately invalidates all previously issued cookies.
pub fn shared_link_cookie_token(link_id: uuid::Uuid, password_hash: &str, key_bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"immich-shared-link-cookie-v2:");
    hasher.update(link_id.as_bytes());
    hasher.update(b":");
    hasher.update(password_hash.as_bytes());
    hasher.update(b":");
    hasher.update(key_bytes);
    hex::encode(hasher.finalize())
}

/// Constant-time byte-slice equality check to prevent timing leaks on token comparisons.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub async fn verify_secret_blocking(secret: String, hash: String) -> bool {
    tokio::task::spawn_blocking(move || verify_secret(&secret, &hash))
        .await
        .unwrap_or(false)
}

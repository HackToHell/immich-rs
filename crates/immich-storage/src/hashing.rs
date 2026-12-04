use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use immich_core::{ApiError, ApiResult, StorageBackend, StorageKey};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;

const HASH_CHUNK_SIZE: u64 = 1024 * 1024;

pub fn sha1_bytes(data: &[u8]) -> Vec<u8> {
    let mut hasher = Sha1::new();
    hasher.update(data);
    hasher.finalize().to_vec()
}

pub fn sha256_bytes(data: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().to_vec()
}

pub fn sha256_array(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// Format an RFC 9530 `Repr-Digest` header value for SHA-256 (`sha-256=:base64:`).
pub fn format_repr_digest_sha256(digest: &[u8]) -> String {
    format!("sha-256=:{}:", BASE64_STANDARD.encode(digest))
}

/// Parse an RFC 9530 `Repr-Digest` header (e.g. `sha-256=:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=:`)
/// and return the 32-byte SHA-256 digest.
pub fn parse_repr_digest_sha256(header: &str) -> ApiResult<[u8; 32]> {
    for member in header.split(',') {
        let member = member.trim();
        let Some((algo, raw_val)) = member.split_once('=') else {
            continue;
        };
        if !algo.trim().eq_ignore_ascii_case("sha-256") {
            continue;
        }
        let val = raw_val.trim();
        let b64 = val
            .strip_prefix(':')
            .and_then(|s| s.strip_suffix(':'))
            .ok_or_else(|| {
                ApiError::BadRequest(format!("invalid Repr-Digest byte-sequence syntax: {header}"))
            })?;
        let decoded = BASE64_STANDARD
            .decode(b64)
            .map_err(|e| ApiError::BadRequest(format!("invalid Repr-Digest base64: {e}")))?;
        let arr: [u8; 32] = decoded.try_into().map_err(|_| {
            ApiError::BadRequest("Repr-Digest sha-256 must decode to 32 bytes".into())
        })?;
        return Ok(arr);
    }
    Err(ApiError::BadRequest(
        "Repr-Digest header does not contain a sha-256 member".into(),
    ))
}

/// Compute SHA-256 of an object in any `StorageBackend`, streaming in 1 MiB range chunks
/// so large objects do not require full buffering in memory.
pub async fn compute_backend_sha256(
    storage: &dyn StorageBackend,
    key: &StorageKey,
    size_hint: Option<u64>,
) -> ApiResult<Vec<u8>> {
    let size = match size_hint {
        Some(sz) => sz,
        None => {
            let meta = storage
                .head(key)
                .await?
                .ok_or_else(|| ApiError::NotFound(format!("object not found: {}", key.as_str())))?;
            if let Some(hash) = meta.sha256 {
                return Ok(hash);
            }
            meta.size
        }
    };

    if size <= HASH_CHUNK_SIZE {
        let bytes = storage.get_bytes(key).await?;
        return Ok(sha256_bytes(&bytes));
    }

    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    while offset < size {
        let end = (offset + HASH_CHUNK_SIZE).min(size);
        let chunk = storage.get_range(key, offset..end).await?;
        if chunk.is_empty() {
            return Err(ApiError::Internal(format!(
                "unexpected EOF hashing {} at offset {offset}/{size}",
                key.as_str()
            )));
        }
        hasher.update(&chunk);
        offset += chunk.len() as u64;
    }
    Ok(hasher.finalize().to_vec())
}

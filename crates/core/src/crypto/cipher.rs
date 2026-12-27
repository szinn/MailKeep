use chacha20poly1305::{Nonce, Tag};

const NONCE_LEN: usize = size_of::<Nonce>();
const TAG_LEN: usize = size_of::<Tag>();

/// AEAD ciphertext: layout is `nonce(12) || ct(N) || tag(16)`.
///
/// Storage adapters write `as_bytes()` verbatim. `account_id` is bound at
/// construction time as AAD and must match at decrypt; it is **not** stored
/// in the ciphertext payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ciphertext(Vec<u8>);

impl Ciphertext {
    /// How many bytes longer than the plaintext the ciphertext is.
    pub const OVERHEAD: usize = NONCE_LEN + TAG_LEN;

    /// Returns the on-disk byte representation.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Wrap raw bytes read from storage. No validation here — invalid byte
    /// strings surface as `Error::DecryptionFailed` when the cipher attempts
    /// to decrypt them. `pub` because storage adapters (in separate crates)
    /// need to construct a `Ciphertext` from on-disk bytes before calling
    /// `CipherService::decrypt`.
    #[must_use]
    pub fn from_raw(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// Internal constructor used by `CipherService::encrypt`.
    pub(crate) fn from_parts(nonce: [u8; NONCE_LEN], mut ct_and_tag: Vec<u8>) -> Self {
        let mut out = Vec::with_capacity(NONCE_LEN + ct_and_tag.len());
        out.extend_from_slice(&nonce);
        out.append(&mut ct_and_tag);
        Self(out)
    }

    pub(crate) fn nonce(&self) -> Option<&[u8; NONCE_LEN]> {
        if self.0.len() < NONCE_LEN {
            return None;
        }
        <&[u8; NONCE_LEN]>::try_from(&self.0[..NONCE_LEN]).ok()
    }

    pub(crate) fn ciphertext_and_tag(&self) -> &[u8] {
        if self.0.len() < NONCE_LEN { &[] } else { &self.0[NONCE_LEN..] }
    }
}

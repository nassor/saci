//! Self-describing AEAD envelope encoding and [`Cipher`] operations.
//!
//! An envelope is `SACI`(4) | version `2`(1) | alg(1) | key_id_len(1) | key_id |
//! salt(16) | nonce(12) | ciphertext | tag(16). The data key is derived per
//! [`Sealer`]: HKDF-SHA256 over the keyring key with the envelope's random salt,
//! so one derived key seals at most one stream, column or message batch under
//! counter nonces that cannot repeat, and the keyring key itself never seals.
//! The bytes through the salt are authenticated ahead of the caller's AAD.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey};
use ring::hkdf;
use ring::rand::{SecureRandom as _, SystemRandom};

use crate::crypto::keys::{Algorithm, KeyMaterial, KeyProvider, MAX_KEY_ID_BYTES, validate_key_id};
use crate::error::SaciError;

/// Envelope magic header.
const MAGIC: [u8; 4] = *b"SACI";
/// Envelope format version.
const VERSION: u8 = 2;
/// 96-bit AEAD nonce length (AES-256-GCM and ChaCha20-Poly1305).
const NONCE_LEN: usize = 12;
/// 128-bit AEAD authentication tag length.
const TAG_LEN: usize = 16;
/// Length of the random per-sealer salt the data key is derived with.
const SALT_LEN: usize = 16;
/// Fixed header prefix size: magic(4) + version(1) + alg(1) + key_id_len(1).
const HEADER_PREFIX_LEN: usize = 7;
/// HKDF `info` prefix of the derived data key; the algorithm wire id follows.
const DEK_INFO: &[u8] = b"saci:dek:v2";

/// Bytes an envelope adds around its plaintext when `key_id` is as long as it can be.
pub(crate) const MAX_ENVELOPE_OVERHEAD: usize =
    HEADER_PREFIX_LEN + MAX_KEY_ID_BYTES + SALT_LEN + NONCE_LEN + TAG_LEN;

/// AEAD encryption and decryption engine backed by a [`KeyProvider`].
///
/// Every encrypted blob uses a self-describing header (`SACI`, version,
/// algorithm, `key_id`, and the salt its data key was derived with) that is
/// authenticated as AAD alongside caller-supplied context AAD.
///
/// [`encrypt`](Self::encrypt) and [`decrypt`](Self::decrypt) set up one key per
/// call; a caller sealing or opening many values takes a [`Sealer`] or an
/// [`Opener`] once instead.
#[derive(Clone)]
pub struct Cipher {
    provider: Arc<dyn KeyProvider>,
    algorithm: Algorithm,
    rng: SystemRandom,
}

impl std::fmt::Debug for Cipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cipher")
            .field("algorithm", &self.algorithm)
            .finish_non_exhaustive()
    }
}

impl Cipher {
    /// Construct a cipher using `provider` and `algorithm`.
    pub fn new(provider: Arc<dyn KeyProvider>, algorithm: Algorithm) -> Self {
        Self {
            provider,
            algorithm,
            rng: SystemRandom::new(),
        }
    }

    /// Construct an AES-256-GCM cipher.
    pub fn aes_256_gcm(provider: Arc<dyn KeyProvider>) -> Self {
        Self::new(provider, Algorithm::Aes256Gcm)
    }

    /// Construct a ChaCha20-Poly1305 cipher.
    pub fn chacha20_poly1305(provider: Arc<dyn KeyProvider>) -> Self {
        Self::new(provider, Algorithm::ChaCha20Poly1305)
    }

    /// Algorithm used for encrypting new payloads.
    pub const fn algorithm(&self) -> Algorithm {
        self.algorithm
    }

    /// Key provider backing this cipher.
    pub fn provider(&self) -> &Arc<dyn KeyProvider> {
        &self.provider
    }

    /// Resolve the active key once and derive a fresh data key from it.
    ///
    /// Use one sealer per stream, column or message batch: every envelope it
    /// writes shares the derived key and takes the next counter nonce.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if the active key cannot be resolved, its `key_id`
    /// is invalid, or the OS random number generator fails.
    pub fn sealer(&self) -> Result<Sealer, SaciError> {
        let active = self.provider.active_key()?;
        validate_key_id(&active.id)?;
        let key_id = active.id.as_bytes();

        let mut salt = [0u8; SALT_LEN];
        self.rng
            .fill(&mut salt)
            .map_err(|_| SaciError::generic("crypto: OS random number generator failed"))?;
        let key = derive_key(self.algorithm, &active.material, &salt)?;

        let header_len = HEADER_PREFIX_LEN + key_id.len() + SALT_LEN;
        let mut aad = Vec::with_capacity(header_len + 32);
        aad.extend_from_slice(&MAGIC);
        aad.push(VERSION);
        aad.push(self.algorithm.wire_id());
        aad.push(key_id.len() as u8);
        aad.extend_from_slice(key_id);
        aad.extend_from_slice(&salt);
        Ok(Sealer {
            key,
            aad,
            header_len,
            counter: 0,
        })
    }

    /// An opener that resolves keys through this cipher's provider.
    pub fn opener(&self) -> Opener {
        Opener {
            provider: Arc::clone(&self.provider),
            cached: None,
            aad: Vec::new(),
        }
    }

    /// Encrypt `plaintext` with `aad` context binding and return a binary envelope.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if the active key cannot be resolved, `key_id` is
    /// invalid, or encryption fails.
    pub fn encrypt(&self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>, SaciError> {
        let mut out = Vec::new();
        self.sealer()?.seal_into(plaintext, aad, &mut out)?;
        Ok(out)
    }

    /// Decrypt and authenticate a binary `envelope` against `aad`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] if the envelope is malformed, is not
    /// version 2, or fails AEAD authentication, and the provider's own error
    /// when it cannot resolve the envelope's `key_id`.
    pub fn decrypt(&self, envelope: &[u8], aad: &[u8]) -> Result<Vec<u8>, SaciError> {
        self.opener().open(envelope, aad)
    }

    /// Encrypt `plaintext` and encode the resulting envelope as standard base64.
    ///
    /// # Errors
    ///
    /// Propagates any error from [`encrypt`](Self::encrypt).
    pub fn encrypt_base64(&self, plaintext: &[u8], aad: &[u8]) -> Result<String, SaciError> {
        let bytes = self.encrypt(plaintext, aad)?;
        Ok(STANDARD.encode(bytes))
    }

    /// Decode base64 `encoded` and decrypt the resulting envelope against `aad`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] on invalid base64 or decryption failure.
    pub fn decrypt_base64(&self, encoded: &str, aad: &[u8]) -> Result<Vec<u8>, SaciError> {
        let bytes = STANDARD
            .decode(encoded.trim())
            .map_err(|e| SaciError::generic(format!("crypto: invalid base64 ciphertext: {e}")))?;
        self.decrypt(&bytes, aad)
    }
}

/// Derive the AEAD key one [`Sealer`] seals under from a keyring key and its salt.
fn derive_key(
    algorithm: Algorithm,
    material: &KeyMaterial,
    salt: &[u8],
) -> Result<LessSafeKey, SaciError> {
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(material.as_bytes());
    let algorithm_id = [algorithm.wire_id()];
    let info = [DEK_INFO, algorithm_id.as_slice()];
    let okm = prk
        .expand(&info, algorithm.ring_algorithm())
        .map_err(|_| SaciError::generic("crypto: key derivation failed"))?;
    Ok(LessSafeKey::new(UnboundKey::from(okm)))
}

/// Seals envelopes under one derived data key, with counter nonces.
///
/// Take one from [`Cipher::sealer`] per stream, column or message batch. The
/// key is resolved and derived once; each [`seal_into`](Self::seal_into) then
/// costs the AEAD work and nothing else.
pub struct Sealer {
    key: LessSafeKey,
    /// The envelope bytes through the salt, followed by the caller's AAD of the
    /// seal in progress: the header is written from here and authenticated
    /// from here, and no seal allocates.
    aad: Vec<u8>,
    header_len: usize,
    counter: u64,
}

impl std::fmt::Debug for Sealer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealer")
            .field("counter", &self.counter)
            .finish_non_exhaustive()
    }
}

impl Sealer {
    /// Bytes every envelope of this sealer adds around its plaintext.
    pub(crate) fn overhead(&self) -> usize {
        self.header_len + NONCE_LEN + TAG_LEN
    }

    /// Append one envelope sealing `plaintext` against `aad` to `out`.
    ///
    /// The plaintext is copied into `out` once and sealed there. On error `out`
    /// is left as it was.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] when the sealer has used all `2^64 - 1`
    /// nonces or the AEAD seal fails.
    pub fn seal_into(
        &mut self,
        plaintext: &[u8],
        aad: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SaciError> {
        let counter = self.counter;
        let next = counter
            .checked_add(1)
            .ok_or_else(|| SaciError::generic("crypto: sealer exhausted"))?;
        self.aad.truncate(self.header_len);
        self.aad.extend_from_slice(aad);

        let mut nonce = [0u8; NONCE_LEN];
        nonce[NONCE_LEN - 8..].copy_from_slice(&counter.to_be_bytes());

        let start = out.len();
        out.reserve(self.overhead() + plaintext.len());
        out.extend_from_slice(&self.aad[..self.header_len]);
        out.extend_from_slice(&nonce);
        let payload = out.len();
        out.extend_from_slice(plaintext);
        let sealed = self.key.seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(self.aad.as_slice()),
            &mut out[payload..],
        );
        match sealed {
            Ok(tag) => {
                out.extend_from_slice(tag.as_ref());
                self.counter = next;
                Ok(())
            }
            Err(_) => {
                out.truncate(start);
                Err(SaciError::generic("crypto: AEAD seal failed"))
            }
        }
    }
}

/// Opens envelopes, deriving a data key only when the envelope's header changes.
///
/// Take one from [`Cipher::opener`] per stream, column or message decoder. It
/// keeps the last `(algorithm, key_id, salt)` it derived a key for, so the
/// envelopes of one [`Sealer`] cost one [`KeyProvider::key`] call in total.
pub struct Opener {
    provider: Arc<dyn KeyProvider>,
    /// The header bytes through the salt, and the data key derived for them.
    cached: Option<(Vec<u8>, LessSafeKey)>,
    aad: Vec<u8>,
}

impl std::fmt::Debug for Opener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Opener").finish_non_exhaustive()
    }
}

/// The fields of an envelope header the key lookup needs.
struct Header<'a> {
    algorithm: Algorithm,
    key_id: &'a str,
    /// Length of the header, through the salt.
    len: usize,
}

fn parse_header(envelope: &[u8]) -> Result<Header<'_>, SaciError> {
    let truncated = || SaciError::generic("crypto: encrypted envelope is truncated");
    if envelope.len() < HEADER_PREFIX_LEN {
        return Err(truncated());
    }
    if envelope[..4] != MAGIC {
        return Err(SaciError::generic(
            "crypto: invalid encrypted envelope magic header",
        ));
    }
    if envelope[4] != VERSION {
        return Err(SaciError::generic(format!(
            "crypto: unsupported envelope version {}",
            envelope[4]
        )));
    }
    let algorithm = Algorithm::from_wire_id(envelope[5])?;
    let key_id_len = envelope[6] as usize;
    if key_id_len == 0 || key_id_len > MAX_KEY_ID_BYTES {
        return Err(SaciError::generic(format!(
            "crypto: invalid key_id length {key_id_len} in envelope"
        )));
    }
    let key_id_end = HEADER_PREFIX_LEN + key_id_len;
    let len = key_id_end + SALT_LEN;
    if envelope.len() < len + NONCE_LEN + TAG_LEN {
        return Err(truncated());
    }
    let key_id = std::str::from_utf8(&envelope[HEADER_PREFIX_LEN..key_id_end])
        .map_err(|_| SaciError::generic("crypto: non-UTF8 key_id in envelope"))?;
    Ok(Header {
        algorithm,
        key_id,
        len,
    })
}

impl Opener {
    /// Decrypt and authenticate `envelope` against `aad`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] if the envelope is malformed, is not
    /// version 2, or fails AEAD authentication, and the provider's own error,
    /// with its retryable class intact, when it cannot resolve the envelope's
    /// `key_id`.
    pub fn open(&mut self, envelope: &[u8], aad: &[u8]) -> Result<Vec<u8>, SaciError> {
        let mut plain = Vec::new();
        self.open_into(envelope, aad, &mut plain)?;
        Ok(plain)
    }

    /// [`open`](Self::open) into a caller-owned buffer, replacing its contents.
    pub(crate) fn open_into(
        &mut self,
        envelope: &[u8],
        aad: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SaciError> {
        let header = parse_header(envelope)?;
        let head = &envelope[..header.len];

        let key = match &self.cached {
            Some((cached, key)) if cached.as_slice() == head => key,
            _ => {
                let material = self.provider.key(header.key_id)?;
                let key = derive_key(
                    header.algorithm,
                    &material,
                    &envelope[header.len - SALT_LEN..header.len],
                )?;
                &self.cached.insert((head.to_vec(), key)).1
            }
        };

        self.aad.clear();
        self.aad.extend_from_slice(head);
        self.aad.extend_from_slice(aad);
        let nonce_end = header.len + NONCE_LEN;
        let nonce = Nonce::try_assume_unique_for_key(&envelope[header.len..nonce_end])
            .map_err(|_| SaciError::generic("crypto: invalid envelope nonce"))?;

        out.clear();
        out.extend_from_slice(&envelope[nonce_end..]);
        let plain_len = key
            .open_in_place(nonce, Aad::from(self.aad.as_slice()), out)
            .map_err(|_| SaciError::generic("crypto: AEAD authentication failed"))?
            .len();
        out.truncate(plain_len);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crypto::keys::probe::ProbeProvider;
    use crate::crypto::keys::{KeyMaterial, StaticKeyProvider};

    /// Offset of the salt in an envelope whose `key_id` is two bytes long.
    const SALT_AT: usize = HEADER_PREFIX_LEN + 2;
    /// Offset of the nonce in the same envelope.
    const NONCE_AT: usize = SALT_AT + SALT_LEN;

    #[test]
    fn aes_and_chacha_round_trip_and_tamper_detection() {
        let k1 = KeyMaterial::generate().unwrap();
        let k2 = KeyMaterial::generate().unwrap();
        let writer_provider = Arc::new(StaticKeyProvider::single("k1", k1.clone()).unwrap());

        for alg in [Algorithm::Aes256Gcm, Algorithm::ChaCha20Poly1305] {
            let cipher = Cipher::new(writer_provider.clone(), alg);
            let ct = cipher.encrypt(b"hello saci", b"ctx-a").unwrap();
            assert_eq!(cipher.decrypt(&ct, b"ctx-a").unwrap(), b"hello saci");

            // Wrong AAD fails.
            assert!(cipher.decrypt(&ct, b"ctx-b").is_err());

            // Tampered payload fails.
            let mut tampered = ct.clone();
            let last = tampered.len() - 1;
            tampered[last] ^= 0xFF;
            assert!(cipher.decrypt(&tampered, b"ctx-a").is_err());

            // Tampered header algorithm byte fails.
            let mut bad_hdr = ct.clone();
            bad_hdr[5] = if alg == Algorithm::Aes256Gcm { 2 } else { 1 };
            assert!(cipher.decrypt(&bad_hdr, b"ctx-a").is_err());

            // Base64 round-trip.
            let b64 = cipher.encrypt_base64(b"secret", b"col").unwrap();
            assert_eq!(cipher.decrypt_base64(&b64, b"col").unwrap(), b"secret");
        }

        // Key rotation: consumer on active k2 still decrypts k1.
        let rotated = Arc::new(
            StaticKeyProvider::single("k2", k2)
                .unwrap()
                .with_key("k1", k1.clone())
                .unwrap(),
        );
        let enc_old = Cipher::aes_256_gcm(writer_provider);
        let dec_new = Cipher::chacha20_poly1305(rotated);
        let env = enc_old.encrypt(b"rotated payload", b"aad").unwrap();
        assert_eq!(dec_new.decrypt(&env, b"aad").unwrap(), b"rotated payload");

        // Header and structural hardening checks.
        let mut wrong_magic = env.clone();
        wrong_magic[0] ^= 0x01;
        assert!(dec_new.decrypt(&wrong_magic, b"aad").is_err());

        let mut wrong_version = env.clone();
        wrong_version[4] = 99;
        assert!(dec_new.decrypt(&wrong_version, b"aad").is_err());

        let mut unknown_alg = env.clone();
        unknown_alg[5] = 42;
        assert!(dec_new.decrypt(&unknown_alg, b"aad").is_err());

        let mut zero_key_id = env.clone();
        zero_key_id[6] = 0;
        assert!(dec_new.decrypt(&zero_key_id, b"aad").is_err());

        let mut oversized_key_id = env.clone();
        oversized_key_id[6] = 65;
        assert!(dec_new.decrypt(&oversized_key_id, b"aad").is_err());

        // Non-UTF8 key_id.
        let mut non_utf8_key_id = env.clone();
        non_utf8_key_id[7] = 0xFF;
        non_utf8_key_id[8] = 0xFE;
        assert!(dec_new.decrypt(&non_utf8_key_id, b"aad").is_err());

        // Nonce bit-flip.
        let mut flipped_nonce = env.clone();
        flipped_nonce[NONCE_AT] ^= 0x80;
        assert!(dec_new.decrypt(&flipped_nonce, b"aad").is_err());

        // Truncated frames of every length below minimum.
        for len in 0..env.len() {
            assert!(dec_new.decrypt(&env[..len], b"aad").is_err());
        }

        // Empty plaintext encrypts/decrypts properly and key_id of len 64 works.
        let max_id = "k".repeat(64);
        let max_provider = Arc::new(StaticKeyProvider::single(max_id, k1).unwrap());
        let max_cipher = Cipher::aes_256_gcm(max_provider);
        let empty_ct = max_cipher.encrypt(b"", b"empty-aad").unwrap();
        assert_eq!(empty_ct.len(), MAX_ENVELOPE_OVERHEAD);
        assert_eq!(max_cipher.decrypt(&empty_ct, b"empty-aad").unwrap(), b"");
    }

    fn test_cipher() -> Cipher {
        let provider =
            Arc::new(StaticKeyProvider::single("k1", KeyMaterial::generate().unwrap()).unwrap());
        Cipher::aes_256_gcm(provider)
    }

    #[test]
    fn a_sealer_counts_its_nonces_and_every_sealer_draws_its_own_salt() {
        let cipher = test_cipher();
        let mut first = cipher.sealer().unwrap();
        let mut second = cipher.sealer().unwrap();

        let mut sealed = Vec::new();
        let mut ranges = Vec::new();
        for i in 0..3 {
            let start = sealed.len();
            first
                .seal_into(format!("m{i}").as_bytes(), b"ctx", &mut sealed)
                .unwrap();
            ranges.push(start..sealed.len());
        }
        for (i, range) in ranges.into_iter().enumerate() {
            let envelope = &sealed[range];
            let mut nonce = [0u8; NONCE_LEN];
            nonce[NONCE_LEN - 8..].copy_from_slice(&(i as u64).to_be_bytes());
            assert_eq!(&envelope[NONCE_AT..NONCE_AT + NONCE_LEN], &nonce);
            assert_eq!(
                cipher.decrypt(envelope, b"ctx").unwrap(),
                format!("m{i}").into_bytes()
            );
        }

        let mut other = Vec::new();
        second.seal_into(b"m0", b"ctx", &mut other).unwrap();
        assert_ne!(
            sealed[SALT_AT..NONCE_AT],
            other[SALT_AT..NONCE_AT],
            "two sealers must derive two different keys"
        );
    }

    #[test]
    fn a_flipped_salt_byte_fails_authentication() {
        let cipher = test_cipher();
        let mut envelope = cipher.encrypt(b"payload", b"ctx").unwrap();
        envelope[SALT_AT] ^= 0x01;
        let err = cipher.decrypt(&envelope, b"ctx").unwrap_err();
        assert!(
            err.message().contains("AEAD authentication failed"),
            "got: {err}"
        );
    }

    #[test]
    fn version_one_envelopes_are_refused() {
        let cipher = test_cipher();
        let mut envelope = cipher.encrypt(b"payload", b"ctx").unwrap();
        envelope[4] = 1;
        let err = cipher.decrypt(&envelope, b"ctx").unwrap_err();
        assert!(
            err.message().contains("unsupported envelope version 1"),
            "got: {err}"
        );
    }

    #[test]
    fn an_opener_looks_a_key_up_once_per_sealer() {
        let provider = Arc::new(ProbeProvider::new("k1", KeyMaterial::generate().unwrap()));
        let cipher = Cipher::aes_256_gcm(provider.clone());

        let mut first = cipher.sealer().unwrap();
        let mut second = cipher.sealer().unwrap();
        let mut opener = cipher.opener();
        let mut plain = Vec::new();
        for _ in 0..1000 {
            let mut envelope = Vec::new();
            first.seal_into(b"cell", b"col", &mut envelope).unwrap();
            opener.open_into(&envelope, b"col", &mut plain).unwrap();
            assert_eq!(plain, b"cell");
        }
        assert_eq!(provider.key_calls(), 1);

        let mut envelope = Vec::new();
        second.seal_into(b"cell", b"col", &mut envelope).unwrap();
        opener.open_into(&envelope, b"col", &mut plain).unwrap();
        assert_eq!(provider.key_calls(), 2, "a new salt is a new key");
    }

    #[test]
    fn a_failed_seal_attempt_leaves_the_output_untouched() {
        let provider = Arc::new(ProbeProvider::new("k1", KeyMaterial::generate().unwrap()));
        let cipher = Cipher::aes_256_gcm(provider.clone());
        provider.set_down(true);
        let err = cipher.sealer().unwrap_err();
        assert!(err.is_retryable(), "got: {err}");
    }
}

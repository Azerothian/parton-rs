//! A jsonwebtoken [`CryptoProvider`] over [`ring`] (feature `ring`).
//!
//! jsonwebtoken 12 ships providers for `aws-lc-rs` and RustCrypto (which pulls
//! the `rsa` crate, RUSTSEC-2023-0071) but its crypto is pluggable, so this is
//! the third: every algorithm jsonwebtoken knows (`RS*`, `PS*`, `ES256`,
//! `ES384`, `EdDSA`, `HS*`) for both signing and verification, on the same
//! `ring` rustls already uses. parton-axum-oauth itself only verifies, and
//! never accepts `HS*` (refused before a key is tried); the signers are there
//! so an app (or a test) that also signs with jsonwebtoken can use one
//! provider.
//!
//! RSA verification takes keys of 2048 to 8192 bits, like the `aws-lc-rs`
//! provider. The one [`KeyUtils`] entry ring cannot serve is reading `n`/`e`
//! out of a DER RSA *public* key (ring has no public parser for it): it
//! returns an error instead (only `Jwk::from_decoding_key` on such a key
//! needs it; JWKS keys arrive as components and never do).

use jsonwebtoken::crypto::{CryptoProvider, JwtSigner, JwtVerifier, KeyUtils};
use jsonwebtoken::errors::{new_error, ErrorKind, Result};
use jsonwebtoken::jwk::{EllipticCurve, ThumbprintHash};
use jsonwebtoken::signature::{self, Signer, Verifier};
use jsonwebtoken::{Algorithm, AlgorithmFamily, DecodingKey, DecodingKeyKind, EncodingKey};
use ring::rand::SystemRandom;
use ring::signature::{self as sig, KeyPair};
use ring::{digest, hmac};

/// The ring-backed [`CryptoProvider`]. parton-axum-oauth installs it as the
/// process default on first use when the `ring` feature is on (and
/// `aws-lc-rs` is not); [`crate::install_crypto_provider`] does it eagerly.
pub static RING_PROVIDER: CryptoProvider = CryptoProvider {
    signer_factory: new_signer,
    verifier_factory: new_verifier,
    key_utils: KeyUtils {
        rsa_pub_components_from_private_key: rsa_components_from_private_key,
        rsa_pub_components_from_public_key: rsa_components_from_public_key,
        ec_pub_components_from_private_key: ec_components_from_private_key,
        ed_pub_components_from_private_key,
        compute_digest,
    },
};

// ring's errors carry no detail (and are not `std::error::Error` without its
// `std` feature); the token check maps every failure to "bad signature".
fn sig_err<E>(_: E) -> signature::Error {
    signature::Error::new()
}

fn family(found: AlgorithmFamily, want: AlgorithmFamily) -> Result<()> {
    if found == want {
        Ok(())
    } else {
        Err(new_error(ErrorKind::InvalidKeyFormat))
    }
}

// ---- verification ---------------------------------------------------------

enum Check {
    Rsa(&'static sig::RsaParameters),
    Public(&'static dyn sig::VerificationAlgorithm),
    Hmac(hmac::Algorithm),
}

struct RingVerifier {
    alg: Algorithm,
    check: Check,
    key: DecodingKey,
}

impl Verifier<Vec<u8>> for RingVerifier {
    fn verify(&self, msg: &[u8], signature: &Vec<u8>) -> std::result::Result<(), signature::Error> {
        match (&self.check, self.key.kind()) {
            (Check::Rsa(params), DecodingKeyKind::RsaModulusExponent { n, e }) => {
                sig::RsaPublicKeyComponents { n, e }
                    .verify(params, msg, signature)
                    .map_err(sig_err)
            }
            (Check::Rsa(params), DecodingKeyKind::SecretOrDer(der)) => {
                sig::UnparsedPublicKey::new(*params, der)
                    .verify(msg, signature)
                    .map_err(sig_err)
            }
            (Check::Public(alg), DecodingKeyKind::SecretOrDer(bytes)) => {
                sig::UnparsedPublicKey::new(*alg, bytes)
                    .verify(msg, signature)
                    .map_err(sig_err)
            }
            (Check::Hmac(alg), DecodingKeyKind::SecretOrDer(secret)) => {
                hmac::verify(&hmac::Key::new(*alg, secret), msg, signature).map_err(sig_err)
            }
            _ => Err(signature::Error::new()),
        }
    }
}

impl JwtVerifier for RingVerifier {
    fn algorithm(&self) -> Algorithm {
        self.alg
    }
}

fn new_verifier(alg: &Algorithm, key: &DecodingKey) -> Result<Box<dyn JwtVerifier>> {
    use AlgorithmFamily as F;
    let (want, check) = match alg {
        Algorithm::HS256 => (F::Hmac, Check::Hmac(hmac::HMAC_SHA256)),
        Algorithm::HS384 => (F::Hmac, Check::Hmac(hmac::HMAC_SHA384)),
        Algorithm::HS512 => (F::Hmac, Check::Hmac(hmac::HMAC_SHA512)),
        Algorithm::RS256 => (F::Rsa, Check::Rsa(&sig::RSA_PKCS1_2048_8192_SHA256)),
        Algorithm::RS384 => (F::Rsa, Check::Rsa(&sig::RSA_PKCS1_2048_8192_SHA384)),
        Algorithm::RS512 => (F::Rsa, Check::Rsa(&sig::RSA_PKCS1_2048_8192_SHA512)),
        Algorithm::PS256 => (F::Rsa, Check::Rsa(&sig::RSA_PSS_2048_8192_SHA256)),
        Algorithm::PS384 => (F::Rsa, Check::Rsa(&sig::RSA_PSS_2048_8192_SHA384)),
        Algorithm::PS512 => (F::Rsa, Check::Rsa(&sig::RSA_PSS_2048_8192_SHA512)),
        Algorithm::ES256 => (F::Ec, Check::Public(&sig::ECDSA_P256_SHA256_FIXED)),
        Algorithm::ES384 => (F::Ec, Check::Public(&sig::ECDSA_P384_SHA384_FIXED)),
        Algorithm::EdDSA => (F::Ed, Check::Public(&sig::ED25519)),
        _ => return Err(new_error(ErrorKind::InvalidAlgorithm)),
    };
    family(key.family(), want)?;
    Ok(Box::new(RingVerifier {
        alg: *alg,
        check,
        key: key.clone(),
    }))
}

// ---- signing --------------------------------------------------------------

enum SignKey {
    Hmac(hmac::Key),
    Rsa(sig::RsaKeyPair, &'static dyn sig::RsaEncoding),
    Ecdsa(sig::EcdsaKeyPair),
    Ed25519(sig::Ed25519KeyPair),
}

struct RingSigner {
    alg: Algorithm,
    key: SignKey,
}

impl Signer<Vec<u8>> for RingSigner {
    fn try_sign(&self, msg: &[u8]) -> std::result::Result<Vec<u8>, signature::Error> {
        let rng = SystemRandom::new();
        match &self.key {
            SignKey::Hmac(k) => Ok(hmac::sign(k, msg).as_ref().to_vec()),
            SignKey::Rsa(k, padding) => {
                let mut out = vec![0; k.public().modulus_len()];
                k.sign(*padding, &rng, msg, &mut out).map_err(sig_err)?;
                Ok(out)
            }
            SignKey::Ecdsa(k) => Ok(k.sign(&rng, msg).map_err(sig_err)?.as_ref().to_vec()),
            SignKey::Ed25519(k) => Ok(k.sign(msg).as_ref().to_vec()),
        }
    }
}

impl JwtSigner for RingSigner {
    fn algorithm(&self) -> Algorithm {
        self.alg
    }
}

fn rsa_pair(key: &EncodingKey) -> Result<sig::RsaKeyPair> {
    family(key.family(), AlgorithmFamily::Rsa)?;
    sig::RsaKeyPair::from_der(key.as_bytes())
        .map_err(|e| new_error(ErrorKind::InvalidRsaKey(e.to_string())))
}

fn ecdsa_pair(key: &[u8], alg: &'static sig::EcdsaSigningAlgorithm) -> Result<sig::EcdsaKeyPair> {
    sig::EcdsaKeyPair::from_pkcs8(alg, key, &SystemRandom::new())
        .map_err(|_| new_error(ErrorKind::InvalidEcdsaKey))
}

fn new_signer(alg: &Algorithm, key: &EncodingKey) -> Result<Box<dyn JwtSigner>> {
    let hmac_key = |a| -> Result<SignKey> {
        family(key.family(), AlgorithmFamily::Hmac)?;
        Ok(SignKey::Hmac(hmac::Key::new(a, key.as_bytes())))
    };
    let ec_key = |a| -> Result<SignKey> {
        family(key.family(), AlgorithmFamily::Ec)?;
        Ok(SignKey::Ecdsa(ecdsa_pair(key.as_bytes(), a)?))
    };
    let signing = match alg {
        Algorithm::HS256 => hmac_key(hmac::HMAC_SHA256)?,
        Algorithm::HS384 => hmac_key(hmac::HMAC_SHA384)?,
        Algorithm::HS512 => hmac_key(hmac::HMAC_SHA512)?,
        Algorithm::RS256 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PKCS1_SHA256),
        Algorithm::RS384 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PKCS1_SHA384),
        Algorithm::RS512 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PKCS1_SHA512),
        Algorithm::PS256 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PSS_SHA256),
        Algorithm::PS384 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PSS_SHA384),
        Algorithm::PS512 => SignKey::Rsa(rsa_pair(key)?, &sig::RSA_PSS_SHA512),
        Algorithm::ES256 => ec_key(&sig::ECDSA_P256_SHA256_FIXED_SIGNING)?,
        Algorithm::ES384 => ec_key(&sig::ECDSA_P384_SHA384_FIXED_SIGNING)?,
        Algorithm::EdDSA => {
            family(key.family(), AlgorithmFamily::Ed)?;
            SignKey::Ed25519(
                sig::Ed25519KeyPair::from_pkcs8_maybe_unchecked(key.as_bytes())
                    .map_err(|_| new_error(ErrorKind::InvalidEddsaKey))?,
            )
        }
        _ => return Err(new_error(ErrorKind::InvalidAlgorithm)),
    };
    Ok(Box::new(RingSigner {
        alg: *alg,
        key: signing,
    }))
}

// ---- JWK utilities --------------------------------------------------------

fn rsa_components_from_private_key(der: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let pair = sig::RsaKeyPair::from_der(der)
        .map_err(|e| new_error(ErrorKind::InvalidRsaKey(e.to_string())))?;
    let c = sig::RsaPublicKeyComponents::<Vec<u8>>::from(pair.public());
    Ok((c.n, c.e))
}

fn rsa_components_from_public_key(_der: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    Err(new_error(ErrorKind::InvalidRsaKey(
        "the ring provider cannot read the components of a DER RSA public key".into(),
    )))
}

fn ec_components_from_private_key(
    der: &[u8],
    alg: Algorithm,
) -> Result<(EllipticCurve, Vec<u8>, Vec<u8>)> {
    let (signing, curve, len) = match alg {
        Algorithm::ES256 => (
            &sig::ECDSA_P256_SHA256_FIXED_SIGNING,
            EllipticCurve::P256,
            32,
        ),
        Algorithm::ES384 => (
            &sig::ECDSA_P384_SHA384_FIXED_SIGNING,
            EllipticCurve::P384,
            48,
        ),
        _ => return Err(new_error(ErrorKind::InvalidEcdsaKey)),
    };
    let pair = ecdsa_pair(der, signing)?;
    let point = pair.public_key().as_ref();
    if point.len() != 1 + 2 * len || point[0] != 4 {
        return Err(new_error(ErrorKind::InvalidEcdsaKey));
    }
    let (x, y) = point[1..].split_at(len);
    Ok((curve, x.to_vec(), y.to_vec()))
}

fn ed_pub_components_from_private_key(der: &[u8], curve: &EllipticCurve) -> Result<Vec<u8>> {
    match curve {
        EllipticCurve::Ed25519 => Ok(sig::Ed25519KeyPair::from_pkcs8_maybe_unchecked(der)
            .map_err(|_| new_error(ErrorKind::InvalidEddsaKey))?
            .public_key()
            .as_ref()
            .to_vec()),
        _ => Err(new_error(ErrorKind::InvalidAlgorithm)),
    }
}

fn compute_digest(data: &[u8], hash: ThumbprintHash) -> Result<Vec<u8>> {
    let alg = match hash {
        ThumbprintHash::SHA256 => &digest::SHA256,
        ThumbprintHash::SHA384 => &digest::SHA384,
        ThumbprintHash::SHA512 => &digest::SHA512,
        _ => return Err(new_error(ErrorKind::InvalidAlgorithm)),
    };
    Ok(digest::digest(alg, data).as_ref().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::jwk::Jwk;
    use jsonwebtoken::{decode, encode, Header, Validation};
    use serde_json::{json, Value};

    /// Sign and verify through `RING_PROVIDER` itself (not the process
    /// default, which `--all-features` makes aws-lc-rs), directly and through
    /// jsonwebtoken's own token checks; a changed message or signature fails.
    fn round_trip(alg: Algorithm, enc: &EncodingKey, dec: &DecodingKey) {
        let signer = (RING_PROVIDER.signer_factory)(&alg, enc).unwrap();
        let verifier = (RING_PROVIDER.verifier_factory)(&alg, dec).unwrap();
        assert_eq!(signer.algorithm(), alg);
        assert_eq!(verifier.algorithm(), alg);
        let msg = b"header.claims";
        let mut signature = signer.try_sign(msg).unwrap();
        verifier.verify(msg, &signature).unwrap();
        assert!(verifier.verify(b"header.claimz", &signature).is_err());
        signature[0] ^= 1;
        assert!(verifier.verify(msg, &signature).is_err());

        crate::install_crypto_provider();
        let claims = json!({ "sub": "u", "exp": 4_000_000_000u64 });
        let token = encode(&Header::new(alg), &claims, enc).unwrap();
        let mut v = Validation::new(alg);
        v.validate_aud = false;
        assert_eq!(decode::<Value>(&token, dec, &v).unwrap().claims["sub"], "u");
    }

    #[test]
    fn es256_and_es384_sign_and_verify_through_jwk_components() {
        let rng = SystemRandom::new();
        for (alg, signing, curve) in [
            (
                Algorithm::ES256,
                &sig::ECDSA_P256_SHA256_FIXED_SIGNING,
                "P-256",
            ),
            (
                Algorithm::ES384,
                &sig::ECDSA_P384_SHA384_FIXED_SIGNING,
                "P-384",
            ),
        ] {
            let pkcs8 = sig::EcdsaKeyPair::generate_pkcs8(signing, &rng).unwrap();
            let (_, x, y) = ec_components_from_private_key(pkcs8.as_ref(), alg).unwrap();
            let b64 = |b: &[u8]| {
                use base64::Engine;
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
            };
            let jwk: Jwk = serde_json::from_value(
                json!({ "kty": "EC", "crv": curve, "x": b64(&x), "y": b64(&y) }),
            )
            .unwrap();
            round_trip(
                alg,
                &EncodingKey::from_ec_der(pkcs8.as_ref()),
                &DecodingKey::from_jwk(&jwk).unwrap(),
            );
        }
    }

    #[test]
    fn eddsa_signs_and_verifies() {
        let pkcs8 = sig::Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let x =
            ed_pub_components_from_private_key(pkcs8.as_ref(), &EllipticCurve::Ed25519).unwrap();
        round_trip(
            Algorithm::EdDSA,
            &EncodingKey::from_ed_der(pkcs8.as_ref()),
            &DecodingKey::from_ed_der(&x),
        );
    }

    #[test]
    fn hmac_signs_and_verifies() {
        for alg in [Algorithm::HS256, Algorithm::HS384, Algorithm::HS512] {
            round_trip(
                alg,
                &EncodingKey::from_secret(b"a secret").unwrap(),
                &DecodingKey::from_secret(b"a secret").unwrap(),
            );
        }
    }

    /// A throwaway 2048-bit RSA key (PKCS#1 DER), test-only: ring cannot
    /// generate RSA keys.
    const RSA_DER: &[u8] = include_bytes!("testdata/rsa2048.der");

    #[test]
    fn rsa_pkcs1_and_pss_sign_and_verify_through_jwk_components() {
        let (n, e) = rsa_components_from_private_key(RSA_DER).unwrap();
        let dec = DecodingKey::from_rsa_raw_components(&n, &e);
        let enc = EncodingKey::from_rsa_der(RSA_DER);
        for alg in [
            Algorithm::RS256,
            Algorithm::RS384,
            Algorithm::RS512,
            Algorithm::PS256,
            Algorithm::PS384,
            Algorithm::PS512,
        ] {
            round_trip(alg, &enc, &dec);
        }
        // a key of the wrong family is refused before any check
        assert!(new_verifier(&Algorithm::ES256, &dec).is_err());
    }
}

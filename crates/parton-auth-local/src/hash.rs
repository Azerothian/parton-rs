//! Password hashes: argon2id (PHC strings), and the legacy bcrypt hashes
//! (`$2a$` / `$2b$` / `$2y$`) of migrated users, verified and replaced by
//! argon2id at their next login.
//!
//! The old SNP app (`@vostro/c2-module-core` 2.x) stored
//! `bcrypt.hash(password, bcrypt.genSalt(5))` in `user-auths.token` (rows of
//! type `local`): node's `bcrypt` 5, so `$2b$05$<22 salt><31 hash>`.

use std::sync::OnceLock;

use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Algorithm, Argon2, Params, Version};

/// argon2id parameters: memory in KiB, iterations, lanes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashParams {
    pub memory_kib: u32,
    pub iterations: u32,
    pub lanes: u32,
}

impl Default for HashParams {
    /// OWASP's argon2id baseline: 19 MiB, 2 iterations, 1 lane.
    fn default() -> Self {
        HashParams {
            memory_kib: 19 * 1024,
            iterations: 2,
            lanes: 1,
        }
    }
}

/// The scheme of a stored hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Argon2id,
    /// bcrypt, from the old app.
    Bcrypt,
}

/// The scheme of `stored`, or `None` if it is not a hash this crate accepts.
pub fn scheme(stored: &str) -> Option<Scheme> {
    if stored.starts_with("$argon2id$") && PasswordHash::new(stored).is_ok() {
        Some(Scheme::Argon2id)
    } else if (stored.starts_with("$2a$")
        || stored.starts_with("$2b$")
        || stored.starts_with("$2y$"))
        && stored.len() == 60
    {
        Some(Scheme::Bcrypt)
    } else {
        None
    }
}

/// Whether a password matched, and whether its hash should be replaced
/// (legacy scheme, or older argon2 parameters).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verified {
    No,
    Yes { rehash: bool },
}

/// Hashes and verifies passwords. Everything here is CPU-bound: call it
/// from `spawn_blocking`.
#[derive(Debug, Clone)]
pub struct Hasher {
    params: HashParams,
    dummy: std::sync::Arc<OnceLock<String>>,
}

impl Default for Hasher {
    fn default() -> Self {
        Hasher::new(HashParams::default())
    }
}

impl Hasher {
    pub fn new(params: HashParams) -> Self {
        Hasher {
            params,
            dummy: std::sync::Arc::new(OnceLock::new()),
        }
    }

    pub fn params(&self) -> HashParams {
        self.params
    }

    fn argon2(&self) -> Result<Argon2<'static>, String> {
        let p = Params::new(
            self.params.memory_kib,
            self.params.iterations,
            self.params.lanes,
            None,
        )
        .map_err(|e| format!("bad argon2 parameters: {e}"))?;
        Ok(Argon2::new(Algorithm::Argon2id, Version::V0x13, p))
    }

    /// A new argon2id PHC string for `password`.
    pub fn hash(&self, password: &str) -> Result<String, String> {
        let salt = SaltString::generate(&mut OsRng);
        self.argon2()?
            .hash_password(password.as_bytes(), &salt)
            .map(|h| h.to_string())
            .map_err(|e| format!("hashing failed: {e}"))
    }

    /// Check `password` against `stored`. An unknown or malformed hash
    /// never matches.
    pub fn verify(&self, password: &str, stored: &str) -> Verified {
        match scheme(stored) {
            Some(Scheme::Argon2id) => {
                let Ok(parsed) = PasswordHash::new(stored) else {
                    return Verified::No;
                };
                // verify with the hash's own parameters
                let ok = Argon2::default()
                    .verify_password(password.as_bytes(), &parsed)
                    .is_ok();
                if !ok {
                    return Verified::No;
                }
                let current = Params::try_from(&parsed)
                    .map(|p| {
                        p.m_cost() == self.params.memory_kib
                            && p.t_cost() == self.params.iterations
                            && p.p_cost() == self.params.lanes
                    })
                    .unwrap_or(false);
                Verified::Yes { rehash: !current }
            }
            Some(Scheme::Bcrypt) => {
                // node's bcrypt hashes the first 72 bytes, as this does
                if bcrypt::verify(password, stored).unwrap_or(false) {
                    Verified::Yes { rehash: true }
                } else {
                    // a bcrypt check at cost 5 is far quicker than argon2:
                    // pad it so a failure takes as long as for anyone else
                    self.burn(password);
                    Verified::No
                }
            }
            None => {
                self.burn(password);
                Verified::No
            }
        }
    }

    /// Spend as long as verifying a real argon2id hash (for unknown users).
    pub fn burn(&self, password: &str) {
        let dummy = self.dummy.get_or_init(|| {
            self.hash("parton-auth-local dummy password")
                .unwrap_or_default()
        });
        if let Ok(parsed) = PasswordHash::new(dummy) {
            let _ = Argon2::default().verify_password(password.as_bytes(), &parsed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fast() -> Hasher {
        Hasher::new(HashParams {
            memory_kib: 64,
            iterations: 1,
            lanes: 1,
        })
    }

    #[test]
    fn argon2id_round_trips_and_old_parameters_are_rehashed() {
        let h = fast();
        let stored = h.hash("correct horse").unwrap();
        assert!(stored.starts_with("$argon2id$v=19$m=64,t=1,p=1$"));
        assert_eq!(scheme(&stored), Some(Scheme::Argon2id));
        assert_eq!(
            h.verify("correct horse", &stored),
            Verified::Yes { rehash: false }
        );
        assert_eq!(h.verify("wrong", &stored), Verified::No);
        let stronger = Hasher::new(HashParams {
            memory_kib: 128,
            ..h.params()
        });
        assert_eq!(
            stronger.verify("correct horse", &stored),
            Verified::Yes { rehash: true }
        );
    }

    #[test]
    fn c2_bcrypt_hashes_verify_and_ask_for_a_rehash() {
        // what `bcrypt.hash("hunter2", await bcrypt.genSalt(5))` stores
        let legacy = bcrypt::hash_with_result("hunter2", 5)
            .unwrap()
            .format_for_version(bcrypt::Version::TwoB);
        assert!(legacy.starts_with("$2b$05$") && legacy.len() == 60);
        let h = fast();
        assert_eq!(scheme(&legacy), Some(Scheme::Bcrypt));
        assert_eq!(h.verify("hunter2", &legacy), Verified::Yes { rehash: true });
        assert_eq!(h.verify("hunter3", &legacy), Verified::No);
        // `$2a$` / `$2y$` spellings of the same hash verify too
        let two_a = legacy.replacen("$2b$", "$2a$", 1);
        assert_eq!(h.verify("hunter2", &two_a), Verified::Yes { rehash: true });
    }

    #[test]
    fn anything_else_never_matches() {
        let h = fast();
        for bad in [
            "",
            "hunter2",
            "$1$abc$def",
            "$argon2i$v=19$m=64,t=1,p=1$x$y",
            "$2b$05$short",
        ] {
            assert_eq!(scheme(bad), None, "{bad}");
            assert_eq!(h.verify("hunter2", bad), Verified::No, "{bad}");
        }
    }
}

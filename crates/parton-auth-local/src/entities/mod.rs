//! The tables `AuthLocalSlice` owns. None is a gqlize model, and the
//! request role (`parton_app`) is granted nothing on them: only the system
//! (the connecting owner) reads or writes them.

pub mod auth_rate_limit;
pub mod password_reset;
pub mod user_password;

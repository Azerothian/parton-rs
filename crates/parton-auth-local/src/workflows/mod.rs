//! `setPasswordWorkflow`: an admin's (or the system's) password change, as a
//! system-only core mutation. The workflow carries the new password's
//! argon2id hash, never the password.

pub mod set_password;

pub use crate::activities::{AuthLocalActivities, SetPasswordInput};
pub use set_password::{register_workflows, run_set_password, SetPasswordWorkflow};

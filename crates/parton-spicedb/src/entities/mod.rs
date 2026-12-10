//! The tables the materializer writes and row-level security reads.

pub mod authz_checkpoint;
pub mod authz_fence;
pub mod authz_grant;
pub mod authz_member;
pub mod authz_role_token;

pub(crate) fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

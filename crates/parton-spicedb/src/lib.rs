pub mod proto {
    //! The generated SpiceDB v1 client (`authzed.api.v1`) and the message
    //! types it uses.
    #![allow(clippy::all, clippy::pedantic, missing_docs)]
    pub mod authzed {
        pub mod api {
            pub mod v1 {
                tonic::include_proto!("authzed.api.v1");
            }
        }
    }
    pub mod google {
        pub mod rpc {
            tonic::include_proto!("google.rpc");
        }
    }
}

pub mod client;
mod feed;
pub mod model;

pub use client::{
    Authz, AuthzError, AuthzOptions, Changes, Consistency, Filter, Object, Rel, Subject, Update,
};
pub use model::{AuthzSchema, Decomposition, Definition, SchemaError};
pub mod entities;
pub mod materialize;
pub mod slice;
pub use entities as store;

pub use materialize::{authz_version, subject_set, MaterializerSlice, EVERYONE};
pub use slice::{
    SpiceDbConfig, SpiceDbSlice, AUTHZ_FUNCTIONS, ENDPOINT_ALIAS, ENDPOINT_ENV,
    PRESHARED_KEY_ALIAS, PRESHARED_KEY_ENV, SPICEDB_READY, SPICEDB_SCHEMA,
};
pub mod rls;

pub use rls::{Check, Command, Ids, RlsError, RlsPolicies, TablePolicy, MODEL_PERMISSIONS};
pub mod roles;

pub use roles::{base_schema, record_role_writes, role_members, PartonAuthzSlice, SpiceDbRoles};
pub mod permission;

pub use permission::{
    function_name, function_object_id, function_schema, model_schema, SpiceDbPermission,
    SpiceDbPermissions,
};
pub mod structure;
pub mod watch;

pub use structure::{StructureSpec, SyncError};
pub mod copy;

pub use copy::{CopyFollower, RelationCopy, SubjectSource};
pub mod membership;

pub use feed::{WatchLoss, WatchStats};
pub use membership::{RoleMembership, RoleMembershipSlice, RowRoles};
pub use watch::ChangeWatcher;

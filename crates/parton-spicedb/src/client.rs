//! A small SpiceDB client over the generated gRPC API: relationships as
//! values (`item:1#viewer@user:7`), and the calls the materializer and the
//! mutation workflows need.

use std::str::FromStr;

use futures::{Stream, StreamExt};
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::proto::authzed::api::v1 as pb;
use pb::consistency::Requirement;
use pb::permissions_service_client::PermissionsServiceClient;
use pb::schema_service_client::SchemaServiceClient;
use pb::watch_service_client::WatchServiceClient;

/// A SpiceDB call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzError {
    pub message: String,
    /// The gRPC status, when SpiceDB answered.
    pub code: Option<tonic::Code>,
}

impl AuthzError {
    pub fn msg(message: impl Into<String>) -> Self {
        AuthzError {
            message: message.into(),
            code: None,
        }
    }
}

impl std::fmt::Display for AuthzError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for AuthzError {}

impl From<Status> for AuthzError {
    fn from(s: Status) -> Self {
        AuthzError {
            message: format!("spicedb: {:?}: {}", s.code(), s.message()),
            code: Some(s.code()),
        }
    }
}

/// `type:id`
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Object {
    pub ty: String,
    pub id: String,
}

impl Object {
    pub fn new(ty: impl Into<String>, id: impl ToString) -> Self {
        Object {
            ty: ty.into(),
            id: id.to_string(),
        }
    }

    fn pb(&self) -> pb::ObjectReference {
        pb::ObjectReference {
            object_type: self.ty.clone(),
            object_id: self.id.clone(),
        }
    }
}

impl std::fmt::Display for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.ty, self.id)
    }
}

/// `type:id`, `type:id#relation` or `type:*`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Subject {
    pub object: Object,
    pub relation: Option<String>,
}

impl Subject {
    pub fn user(id: impl ToString) -> Self {
        Subject {
            object: Object::new("user", id),
            relation: None,
        }
    }

    pub fn set(ty: impl Into<String>, id: impl ToString, relation: impl Into<String>) -> Self {
        Subject {
            object: Object::new(ty, id),
            relation: Some(relation.into()),
        }
    }

    fn pb(&self) -> pb::SubjectReference {
        pb::SubjectReference {
            object: Some(self.object.pb()),
            optional_relation: self.relation.clone().unwrap_or_default(),
        }
    }
}

impl std::fmt::Display for Subject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.relation {
            Some(r) => write!(f, "{}#{r}", self.object),
            None => write!(f, "{}", self.object),
        }
    }
}

/// `resource#relation@subject`
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Rel {
    pub resource: Object,
    pub relation: String,
    pub subject: Subject,
}

impl Rel {
    pub fn new(resource: Object, relation: impl Into<String>, subject: Subject) -> Self {
        Rel {
            resource,
            relation: relation.into(),
            subject,
        }
    }

    fn pb(&self) -> pb::Relationship {
        pb::Relationship {
            resource: Some(self.resource.pb()),
            relation: self.relation.clone(),
            subject: Some(self.subject.pb()),
            optional_caveat: None,
            optional_expires_at: None,
        }
    }

    fn from_pb(r: pb::Relationship) -> Option<Self> {
        let res = r.resource?;
        let sub = r.subject?;
        let so = sub.object?;
        Some(Rel {
            resource: Object::new(res.object_type, res.object_id),
            relation: r.relation,
            subject: Subject {
                object: Object::new(so.object_type, so.object_id),
                relation: (!sub.optional_relation.is_empty()).then_some(sub.optional_relation),
            },
        })
    }
}

impl std::fmt::Display for Rel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}#{}@{}", self.resource, self.relation, self.subject)
    }
}

fn parse_object(s: &str) -> Option<Object> {
    let (t, i) = s.split_once(':')?;
    (!t.is_empty() && !i.is_empty()).then(|| Object::new(t, i))
}

impl FromStr for Rel {
    type Err = AuthzError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || {
            AuthzError::msg(format!(
                "`{s}` is not `type:id#relation@type:id[#relation]`"
            ))
        };
        let (left, right) = s.split_once('@').ok_or_else(bad)?;
        let (res, rel) = left.split_once('#').ok_or_else(bad)?;
        let (sub, sub_rel) = match right.split_once('#') {
            Some((o, r)) => (o, Some(r.to_string())),
            None => (right, None),
        };
        Ok(Rel {
            resource: parse_object(res).ok_or_else(bad)?,
            relation: rel.to_string(),
            subject: Subject {
                object: parse_object(sub).ok_or_else(bad)?,
                relation: sub_rel,
            },
        })
    }
}

/// A change to one relationship.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Update {
    /// Create or keep.
    Touch(Rel),
    Delete(Rel),
}

impl Update {
    pub fn rel(&self) -> &Rel {
        match self {
            Update::Touch(r) | Update::Delete(r) => r,
        }
    }

    fn pb(&self) -> pb::RelationshipUpdate {
        let (op, r) = match self {
            Update::Touch(r) => (pb::relationship_update::Operation::Touch, r),
            Update::Delete(r) => (pb::relationship_update::Operation::Delete, r),
        };
        pb::RelationshipUpdate {
            operation: op as i32,
            relationship: Some(r.pb()),
        }
    }

    fn from_pb(u: pb::RelationshipUpdate) -> Option<Self> {
        let rel = Rel::from_pb(u.relationship?)?;
        match pb::relationship_update::Operation::try_from(u.operation).ok()? {
            pb::relationship_update::Operation::Delete => Some(Update::Delete(rel)),
            pb::relationship_update::Operation::Create
            | pb::relationship_update::Operation::Touch => Some(Update::Touch(rel)),
            pb::relationship_update::Operation::Unspecified => None,
        }
    }
}

/// How fresh a read must be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Consistency {
    /// Whatever is cheapest (may be slightly stale).
    MinimizeLatency,
    /// At least as fresh as a revision (a write's token).
    AtLeast(String),
    /// Exactly at a revision.
    AtExact(String),
    /// The latest.
    Full,
}

impl Consistency {
    fn pb(&self) -> pb::Consistency {
        let req = match self {
            Consistency::MinimizeLatency => Requirement::MinimizeLatency(true),
            Consistency::AtLeast(t) => {
                Requirement::AtLeastAsFresh(pb::ZedToken { token: t.clone() })
            }
            Consistency::AtExact(t) => {
                Requirement::AtExactSnapshot(pb::ZedToken { token: t.clone() })
            }
            Consistency::Full => Requirement::FullyConsistent(true),
        };
        pb::Consistency {
            requirement: Some(req),
        }
    }
}

/// Which relationships to read or delete.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub relation: Option<String>,
    /// `(type, id)` of the subject.
    pub subject: Option<(String, Option<String>)>,
}

impl Filter {
    pub fn resource_type(ty: impl Into<String>) -> Self {
        Filter {
            resource_type: ty.into(),
            ..Default::default()
        }
    }

    pub fn resource(o: &Object) -> Self {
        Filter {
            resource_type: o.ty.clone(),
            resource_id: Some(o.id.clone()),
            ..Default::default()
        }
    }

    pub fn relation(mut self, r: impl Into<String>) -> Self {
        self.relation = Some(r.into());
        self
    }

    pub fn subject(mut self, ty: impl Into<String>, id: Option<String>) -> Self {
        self.subject = Some((ty.into(), id));
        self
    }

    fn pb(&self) -> pb::RelationshipFilter {
        pb::RelationshipFilter {
            resource_type: self.resource_type.clone(),
            optional_resource_id: self.resource_id.clone().unwrap_or_default(),
            optional_resource_id_prefix: String::new(),
            optional_relation: self.relation.clone().unwrap_or_default(),
            optional_subject_filter: self.subject.as_ref().map(|(t, id)| pb::SubjectFilter {
                subject_type: t.clone(),
                optional_subject_id: id.clone().unwrap_or_default(),
                optional_relation: None,
            }),
        }
    }
}

/// One batch of changes from [`Authz::watch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changes {
    pub updates: Vec<Update>,
    /// The revision these changes bring the reader up to.
    pub through: String,
}

/// Adds `authorization: Bearer <key>` to every call.
#[derive(Clone)]
pub struct Bearer(MetadataValue<tonic::metadata::Ascii>);

impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert("authorization", self.0.clone());
        Ok(req)
    }
}

type Svc = InterceptedService<Channel, Bearer>;

/// A SpiceDB connection. Cheap to clone.
#[derive(Clone)]
pub struct Authz {
    permissions: PermissionsServiceClient<Svc>,
    schema: SchemaServiceClient<Svc>,
    watch: WatchServiceClient<Svc>,
}

impl std::fmt::Debug for Authz {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Authz(..)")
    }
}

impl Authz {
    /// Connect to `endpoint` (`http://spicedb:50051`) with its preshared key.
    pub async fn connect(endpoint: &str, preshared_key: &str) -> Result<Self, AuthzError> {
        let channel = Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| AuthzError::msg(format!("spicedb endpoint `{endpoint}`: {e}")))?
            .connect()
            .await
            .map_err(|e| {
                AuthzError::msg(format!("spicedb: cannot connect to `{endpoint}`: {e}"))
            })?;
        let token: MetadataValue<_> = format!("Bearer {preshared_key}")
            .parse()
            .map_err(|_| AuthzError::msg("spicedb: the preshared key is not a valid header"))?;
        let bearer = Bearer(token);
        Ok(Authz {
            permissions: PermissionsServiceClient::with_interceptor(
                channel.clone(),
                bearer.clone(),
            ),
            schema: SchemaServiceClient::with_interceptor(channel.clone(), bearer.clone()),
            watch: WatchServiceClient::with_interceptor(channel, bearer),
        })
    }

    pub async fn write_schema(&self, schema: &str) -> Result<(), AuthzError> {
        self.schema
            .clone()
            .write_schema(pb::WriteSchemaRequest {
                schema: schema.to_string(),
            })
            .await?;
        Ok(())
    }

    /// The current schema text (empty when none is written).
    pub async fn read_schema(&self) -> Result<String, AuthzError> {
        match self
            .schema
            .clone()
            .read_schema(pb::ReadSchemaRequest {})
            .await
        {
            Ok(r) => Ok(r.into_inner().schema_text),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(String::new()),
            Err(s) => Err(s.into()),
        }
    }

    /// Apply `updates` atomically; returns the revision they were written at.
    pub async fn write(&self, updates: &[Update]) -> Result<String, AuthzError> {
        let r = self
            .permissions
            .clone()
            .write_relationships(pb::WriteRelationshipsRequest {
                updates: updates.iter().map(Update::pb).collect(),
                optional_preconditions: vec![],
                optional_transaction_metadata: None,
            })
            .await?
            .into_inner();
        Ok(r.written_at.map(|t| t.token).unwrap_or_default())
    }

    /// Delete every relationship `filter` matches; returns the revision.
    pub async fn delete(&self, filter: &Filter) -> Result<String, AuthzError> {
        let r = self
            .permissions
            .clone()
            .delete_relationships(pb::DeleteRelationshipsRequest {
                relationship_filter: Some(filter.pb()),
                optional_preconditions: vec![],
                optional_limit: 0,
                optional_allow_partial_deletions: false,
                optional_transaction_metadata: None,
                optional_cursor: None,
            })
            .await?
            .into_inner();
        Ok(r.deleted_at.map(|t| t.token).unwrap_or_default())
    }

    /// Whether `subject` has `permission` on `resource`.
    pub async fn check(
        &self,
        resource: &Object,
        permission: &str,
        subject: &Subject,
        consistency: Consistency,
    ) -> Result<bool, AuthzError> {
        let r = self
            .permissions
            .clone()
            .check_permission(pb::CheckPermissionRequest {
                consistency: Some(consistency.pb()),
                resource: Some(resource.pb()),
                permission: permission.to_string(),
                subject: Some(subject.pb()),
                context: None,
                with_tracing: false,
            })
            .await?
            .into_inner();
        Ok(r.permissionship == pb::check_permission_response::Permissionship::HasPermission as i32)
    }

    /// SpiceDB's current revision (fully consistent): the token of a check
    /// of `resource#permission@subject`, which need not hold. A read of no
    /// relationships returns no token; a check always does.
    pub async fn revision(
        &self,
        resource: &Object,
        permission: &str,
        subject: &Subject,
    ) -> Result<String, AuthzError> {
        let r = self
            .permissions
            .clone()
            .check_permission(pb::CheckPermissionRequest {
                consistency: Some(Consistency::Full.pb()),
                resource: Some(resource.pb()),
                permission: permission.to_string(),
                subject: Some(subject.pb()),
                context: None,
                with_tracing: false,
            })
            .await?
            .into_inner();
        r.checked_at
            .map(|t| t.token)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| AuthzError::msg("spicedb returned no revision"))
    }

    /// Every relationship `filter` matches, and the revision they were read
    /// at.
    pub async fn read(
        &self,
        filter: &Filter,
        consistency: Consistency,
    ) -> Result<(Vec<Rel>, String), AuthzError> {
        let mut stream = self
            .permissions
            .clone()
            .read_relationships(pb::ReadRelationshipsRequest {
                consistency: Some(consistency.pb()),
                relationship_filter: Some(filter.pb()),
                optional_limit: 0,
                optional_cursor: None,
            })
            .await?
            .into_inner();
        let mut out = Vec::new();
        let mut at = String::new();
        while let Some(item) = stream.message().await? {
            if let Some(t) = item.read_at {
                at = t.token;
            }
            if let Some(r) = item.relationship.and_then(Rel::from_pb) {
                out.push(r);
            }
        }
        Ok((out, at))
    }

    /// The ids of every `subject_type` with `permission` on `resource`
    /// (`*` for a wildcard).
    pub async fn lookup_subjects(
        &self,
        resource: &Object,
        permission: &str,
        subject_type: &str,
        consistency: Consistency,
    ) -> Result<Vec<String>, AuthzError> {
        let mut stream = self
            .permissions
            .clone()
            .lookup_subjects(pb::LookupSubjectsRequest {
                consistency: Some(consistency.pb()),
                resource: Some(resource.pb()),
                permission: permission.to_string(),
                subject_object_type: subject_type.to_string(),
                optional_subject_relation: String::new(),
                context: None,
                optional_concrete_limit: 0,
                optional_cursor: None,
                wildcard_option: pb::lookup_subjects_request::WildcardOption::IncludeWildcards
                    as i32,
            })
            .await?
            .into_inner();
        let mut out = Vec::new();
        while let Some(item) = stream.message().await? {
            if let Some(s) = item.subject {
                out.push(s.subject_object_id);
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// The ids of every `resource_type` `subject` has `permission` on.
    pub async fn lookup_resources(
        &self,
        resource_type: &str,
        permission: &str,
        subject: &Subject,
        consistency: Consistency,
    ) -> Result<Vec<String>, AuthzError> {
        let mut stream = self
            .permissions
            .clone()
            .lookup_resources(pb::LookupResourcesRequest {
                consistency: Some(consistency.pb()),
                resource_object_type: resource_type.to_string(),
                permission: permission.to_string(),
                subject: Some(subject.pb()),
                context: None,
                optional_limit: 0,
                optional_cursor: None,
                with_debug: false,
                optional_response_batch_size: 0,
            })
            .await?
            .into_inner();
        let mut out = Vec::new();
        while let Some(item) = stream.message().await? {
            out.push(item.resource_object_id);
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Changes to relationships of `types` (all types when empty) after
    /// `from` (from now when `None`). Checkpoints with no updates still
    /// advance the revision.
    pub async fn watch(
        &self,
        types: &[String],
        from: Option<String>,
    ) -> Result<impl Stream<Item = Result<Changes, AuthzError>> + Send + 'static, AuthzError> {
        let stream = self
            .watch
            .clone()
            .watch(pb::WatchRequest {
                optional_object_types: types.to_vec(),
                optional_start_cursor: from.map(|token| pb::ZedToken { token }),
                optional_relationship_filters: vec![],
                optional_update_kinds: vec![],
            })
            .await?
            .into_inner();
        Ok(stream.map(|item| {
            let r = item?;
            Ok(Changes {
                updates: r.updates.into_iter().filter_map(Update::from_pb).collect(),
                through: r.changes_through.map(|t| t.token).unwrap_or_default(),
            })
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relationships_parse_and_print() {
        for s in [
            "item:1#viewer@user:7",
            "item:1#viewer@role:3#member",
            "item:1#viewer@user:*",
        ] {
            let r: Rel = s.parse().unwrap();
            assert_eq!(r.to_string(), s);
        }
        assert!("item:1@user:7".parse::<Rel>().is_err());
        assert!("item#viewer@user:7".parse::<Rel>().is_err());
    }
}

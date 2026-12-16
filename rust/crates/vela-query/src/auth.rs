use super::{QueryContext, QueryV1, TargetsConfig, exec::ExecPolicy};
use std::path::PathBuf;
#[derive(Clone)]
pub struct AuthContext {
    tenant: Option<String>,
    targets: Option<Vec<String>>,
    policy: ExecPolicy,
    hub: Option<PathBuf>,
}
impl AuthContext {
    pub(crate) fn scoped_dir(&self) -> bool {
        self.policy.tenant_id.is_none()
    }
    #[must_use]
    pub fn bind(
        tenant: Option<String>,
        targets: Option<Vec<String>>,
        policy: ExecPolicy,
        hub: Option<PathBuf>,
        mut catalog: TargetsConfig,
    ) -> QueryContext {
        let auth = Self {
            tenant,
            targets,
            policy,
            hub,
        };
        catalog.targets.retain(|id, _| auth.allows(id));
        if let Some(tenant) = &auth.tenant {
            for entry in catalog.targets.values_mut() {
                if let Some(path) = &mut entry.data_dir {
                    path.push(tenant);
                }
            }
        }
        catalog
            .groups
            .retain(|_, members| members.iter().all(|m| auth.allows(m)));
        let mut quota = auth.policy.to_quota_policy();
        quota.max_budget.max_targets = 8;
        QueryContext {
            node_id: auth.policy.node.clone(),
            data_dir: auth.policy.data_dir.clone(),
            policy: Box::new(quota),
            targets: Some(catalog),
            auth: Some(auth),
            ..Default::default()
        }
    }
    #[must_use]
    pub fn allows(&self, id: &str) -> bool {
        !id.contains("://")
            && self
                .targets
                .as_ref()
                .is_none_or(|v| v.iter().any(|s| s == id))
    }
    #[must_use]
    pub fn permits(&self, op: &str) -> bool {
        self.policy
            .allowed_ops
            .as_ref()
            .is_none_or(|v| v.iter().any(|s| s == op))
    }
    pub(crate) fn tenant_bound(&self) -> bool {
        self.tenant.is_some()
    }
    #[must_use]
    pub fn hub(&self) -> Option<&std::path::Path> {
        self.hub.as_deref()
    }
}
impl QueryContext {
    #[must_use]
    pub fn tenant(&self) -> Option<String> {
        self.auth.as_ref().and_then(|a| a.tenant.clone())
    }
    pub(crate) fn bound(&self, q: &QueryV1) -> QueryV1 {
        let mut q = q.clone();
        if self.auth.is_some() {
            q.tenant_id = self.tenant();
        }
        q
    }
}

impl AuthContext {
    #[must_use]
    pub fn allow_artifact_evidence(&self) -> bool {
        self.policy.allow_artifact_evidence
            && self.allows("local")
            && self.permits("evidence")
            && self.tenant.is_some()
            && self
                .policy
                .tenant_id
                .as_ref()
                .is_none_or(|id| Some(id) == self.tenant.as_ref())
    }
    pub fn artifact(&self, id: &str) -> std::io::Result<vela_fs::artifacts::Download> {
        let denied = || std::io::Error::other("not_found");
        if !self.allow_artifact_evidence() {
            return Err(denied());
        }
        let root = self
            .policy
            .artifact_root
            .as_ref()
            .or(self.policy.data_dir.as_ref())
            .ok_or_else(denied)?;
        vela_fs::artifacts::download(root, self.tenant.as_ref().unwrap(), id)
    }
    #[must_use]
    pub fn artifact_cap(&self) -> u32 {
        self.policy.max_bytes
    }
}

//! Declarative `targets.toml` configuration and target resolution (`local`,
//! `unix`, `ssh`, HTTP and HTTPS transports).

use anyhow::{Context, Result, bail};
use clio_core::protocol::TargetSelector;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub const MAX_FANOUT_CONCURRENCY: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetsConfig {
    #[serde(default = "default_version")]
    pub version: u8,
    #[serde(default)]
    pub targets: BTreeMap<String, TargetEntry>,
    #[serde(default)]
    pub groups: BTreeMap<String, Vec<String>>,
}

const fn default_version() -> u8 {
    1
}

impl Default for TargetsConfig {
    fn default() -> Self {
        Self {
            version: 1,
            targets: BTreeMap::new(),
            groups: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetEntry {
    pub bearer_token_file: Option<PathBuf>,
    pub via: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transport {
    Http {
        origin: String,
        bearer: Option<PathBuf>,
    },
    Local {
        data_dir: Option<PathBuf>,
    },
    Unix {
        socket: PathBuf,
    },
    Ssh {
        destination: String,
        clio_bin: String,
    },
}

impl Transport {
    #[must_use]
    pub fn label(&self) -> String {
        match self {
            Self::Http { origin, .. } => origin.clone(),
            Self::Local { .. } => "local".into(),
            Self::Unix { socket } => format!("unix://{}", socket.display()),
            Self::Ssh { destination, .. } => format!("ssh://{destination}"),
        }
    }

    pub fn parse(raw: &str, data_dir: Option<PathBuf>) -> Result<Self> {
        if raw.starts_with("http://") || raw.starts_with("https://") {
            validate_origin(raw, false)?;
            return Ok(Self::Http {
                origin: raw.trim_end_matches('/').into(),
                bearer: None,
            });
        }
        if raw == "local" {
            return Ok(Self::Local { data_dir });
        }
        if let Some(path) = raw.strip_prefix("unix://") {
            if path.is_empty() || path.contains('\0') {
                bail!("invalid unix target URI `{raw}`");
            }
            return Ok(Self::Unix {
                socket: PathBuf::from(path),
            });
        }
        if let Some(dest) = raw.strip_prefix("ssh://") {
            validate_ssh_destination(dest)?;
            return Ok(Self::Ssh {
                destination: dest.to_owned(),
                clio_bin: "clio".into(),
            });
        }
        bail!(
            "unsupported target transport `{raw}` (expected `local`, `unix://...`, or `ssh://...`)"
        )
    }
}

/// Reject SSH destinations that could inject options (`-o...`) or shell tokens.
pub fn validate_ssh_destination(dest: &str) -> Result<()> {
    if dest.is_empty() || dest.len() > 253 {
        bail!("invalid ssh destination length");
    }
    if dest.starts_with('-') {
        bail!("ssh destination `{dest}` must not begin with `-`");
    }
    if !dest.bytes().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'@' | b':' | b'[' | b']')
    }) {
        bail!("ssh destination `{dest}` contains disallowed characters");
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    pub id: String,
    pub via: Vec<Transport>,
    pub services: Vec<String>,
}

impl TargetsConfig {
    pub fn load_file(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read targets config {}", path.display()))?;
        Self::parse_toml(&text)
    }

    pub fn parse_toml(text: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(text).context("parse targets.toml")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            bail!(
                "unsupported targets.toml version {} (expected 1)",
                self.version
            );
        }
        for (id, entry) in &self.targets {
            if id.is_empty() || id.len() > 128 {
                bail!("invalid target id `{id}`");
            }
            if entry.via.is_empty() {
                bail!("target `{id}` must specify at least one `via` transport");
            }
            if let Some(path) = &entry.bearer_token_file
                && (path.as_os_str().is_empty()
                    || !entry
                        .via
                        .iter()
                        .any(|s| s.starts_with("https://") || s.starts_with("http://")))
            {
                bail!("bearer_token_file requires HTTP origin and non-empty path")
            }
            for raw in &entry.via {
                entry
                    .transport(raw, entry.data_dir.clone())
                    .with_context(|| format!("invalid transport for target `{id}`"))?;
            }
        }
        for (group, members) in &self.groups {
            if group.is_empty() || group.len() > 128 {
                bail!("invalid group name `{group}`");
            }
            if members.is_empty() {
                bail!("group `{group}` must not be empty");
            }
            for member in members {
                if !self.targets.contains_key(member) {
                    bail!("group `{group}` references unknown target `{member}`");
                }
            }
        }
        Ok(())
    }

    /// Resolve a `TargetSelector` into an ordered, deduplicated list of concrete
    /// targets. Inline `ssh://...` or `unix://...` selectors work even without
    /// a `targets.toml` entry for zero-config Mode 0 CLI usage.
    pub fn resolve(
        &self,
        selector: &TargetSelector,
        default_data_dir: Option<PathBuf>,
    ) -> Result<Vec<ResolvedTarget>> {
        match selector {
            TargetSelector::Local => Ok(vec![ResolvedTarget {
                id: "local".into(),
                via: vec![Transport::Local {
                    data_dir: default_data_dir,
                }],
                services: Vec::new(),
            }]),
            TargetSelector::Group { name } => {
                let members = self
                    .groups
                    .get(name)
                    .ok_or_else(|| anyhow::anyhow!("unknown target group `{name}`"))?;
                let mut out = Vec::with_capacity(members.len());
                let mut seen = BTreeSet::new();
                for id in members {
                    if seen.insert(id.clone()) {
                        out.push(self.resolve_one(id, default_data_dir.clone())?);
                    }
                }
                Ok(out)
            }
            TargetSelector::Ids { ids } => {
                let mut out = Vec::with_capacity(ids.len());
                let mut seen = BTreeSet::new();
                for id in ids {
                    if let Some(group) = id.strip_prefix('@') {
                        let members = self
                            .groups
                            .get(group)
                            .ok_or_else(|| anyhow::anyhow!("unknown target group `{group}`"))?;
                        for m in members {
                            if seen.insert(m.clone()) {
                                out.push(self.resolve_one(m, default_data_dir.clone())?);
                            }
                        }
                    } else if seen.insert(id.clone()) {
                        out.push(self.resolve_one(id, default_data_dir.clone())?);
                    }
                }
                Ok(out)
            }
        }
    }

    fn resolve_one(&self, id: &str, default_data_dir: Option<PathBuf>) -> Result<ResolvedTarget> {
        if id == "local" {
            return Ok(ResolvedTarget {
                id: "local".into(),
                via: vec![Transport::Local {
                    data_dir: default_data_dir,
                }],
                services: Vec::new(),
            });
        }
        if let Some(entry) = self.targets.get(id) {
            let mut via = Vec::with_capacity(entry.via.len());
            for raw in &entry.via {
                via.push(entry.transport(
                    raw,
                    entry.data_dir.clone().or_else(|| default_data_dir.clone()),
                )?);
            }
            return Ok(ResolvedTarget {
                id: id.to_owned(),
                via,
                services: entry.services.clone(),
            });
        }
        if id.starts_with("ssh://") || id.starts_with("unix://") {
            let t = Transport::parse(id, default_data_dir)?;
            return Ok(ResolvedTarget {
                id: id.to_owned(),
                via: vec![t],
                services: Vec::new(),
            });
        }
        bail!(
            "unknown target `{id}` (define in targets.toml or pass `ssh://host` / `unix:///path`)"
        )
    }
}

/// An endpoint is an origin, never a URL containing credentials or a query.
pub fn validate_origin(url: &str, authenticated: bool) -> Result<()> {
    let uri: http::Uri = url.parse()?;
    let host = uri.host().context("missing host")?;
    if uri.path() != "/"
        || uri.query().is_some()
        || url.contains(['@', '#', '\\'])
        || !matches!(uri.scheme_str(), Some("https" | "http"))
    {
        bail!("invalid HTTP origin")
    }
    if authenticated
        && uri.scheme_str() != Some("https")
        && !matches!(host, "localhost" | "127.0.0.1" | "[::1]")
    {
        bail!("bearer tokens require HTTPS outside loopback")
    }
    Ok(())
}
pub fn token(path: &Path) -> Result<String> {
    let raw = std::fs::read_to_string(path)?;
    let value = raw.trim();
    if value.is_empty() || value.len() > 4096 || !value.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("invalid bearer token file")
    }
    Ok(value.into())
}
impl TargetEntry {
    fn transport(&self, raw: &str, data_dir: Option<PathBuf>) -> Result<Transport> {
        if raw.starts_with("https://") || raw.starts_with("http://") {
            validate_origin(raw, self.bearer_token_file.is_some())?;
            return Ok(Transport::Http {
                origin: raw.trim_end_matches('/').into(),
                bearer: self.bearer_token_file.clone(),
            });
        }
        Transport::parse(raw, data_dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_targets_toml_and_rejects_option_injection_in_ssh_dest() {
        let cfg = TargetsConfig::parse_toml(
            r#"
version = 1

[targets.web-1]
via = ["unix:///run/clio/query.sock", "ssh://ops@web-1.example"]
services = ["api"]

[targets.web-2]
via = ["ssh://web-2.example"]

[groups]
prod = ["web-1", "web-2"]
"#,
        )
        .unwrap();
        let resolved = cfg
            .resolve(
                &TargetSelector::Group {
                    name: "prod".into(),
                },
                None,
            )
            .unwrap();
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0].id, "web-1");
        assert_eq!(resolved[0].via.len(), 2);

        // Reject option injection or shell metacharacters in ssh:// target.
        assert!(Transport::parse("ssh://-oProxyCommand=sh", None).is_err());
        assert!(Transport::parse("ssh://host;rm -rf /", None).is_err());
        assert!(Transport::parse("ssh://host $(id)", None).is_err());
    }
}

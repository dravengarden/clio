//! Validates every shipped Stage D configuration profile (`examples/profiles/`)
//! against Clio's live strict parsers and preflight validators so reference
//! profiles never drift from shipped schemas.

use clio_core::protocol::QueryV1;
use clio_query::exec::ExecPolicy;
use clio_server::{ClioConfig, artifacts, assertions, pins, services};
use clio_spool::ShipConfig;
use std::{
    fs,
    path::{Path, PathBuf},
};

struct TempRoot(PathBuf);
impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl TempRoot {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!("clio-profile-{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(p.join("data")).unwrap();
        fs::create_dir_all(p.join("spool")).unwrap();
        fs::create_dir_all(p.join("secrets")).unwrap();
        Self(p)
    }
    fn materialize_secrets(&self, toml_text: &str) -> String {
        let mut out = toml_text
            .replace(
                "/var/lib/clio-ship",
                &self.0.join("spool").display().to_string(),
            )
            .replace("/var/lib/clio", &self.0.join("data").display().to_string())
            .replace(
                "/run/secrets/",
                &format!("{}/", self.0.join("secrets").display()),
            );
        // Materialize every referenced secret file with unique private tokens.
        for (idx, line) in out.lines().enumerate() {
            if let Some((_, rhs)) = line.split_once('=')
                && let Some(path_str) = rhs
                    .trim()
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                && path_str.starts_with(&self.0.join("secrets").display().to_string())
            {
                let p = Path::new(path_str);
                fs::write(p, format!("secret-token-{idx}")).unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(p, fs::Permissions::from_mode(0o600)).unwrap();
                }
            }
        }
        // Keep trailing newline stable.
        if !out.ends_with('\n') {
            out.push('\n');
        }
        out
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn reference_profiles_pass_strict_preflight_and_schema_validation() {
    let root = repo_root();

    for profile in ["infra-ops", "agent-dev", "frontier-eval"] {
        let dir = root.join("examples/profiles").join(profile);
        let raw = fs::read_to_string(dir.join("clio.toml"))
            .unwrap_or_else(|e| panic!("read {profile}/clio.toml: {e}"));
        let tmp = TempRoot::new(profile);
        let materialized = tmp.materialize_secrets(&raw);
        let cfg: ClioConfig = toml::from_str(&materialized)
            .unwrap_or_else(|e| panic!("parse {profile}/clio.toml: {e}"));
        cfg.logs_policy()
            .unwrap_or_else(|e| panic!("{profile} logs_policy: {e}"));
        cfg.traces_policy()
            .unwrap_or_else(|e| panic!("{profile} traces_policy: {e}"));
        cfg.validate_secret_isolation()
            .unwrap_or_else(|e| panic!("{profile} secret_isolation: {e}"));
        services::validate(&cfg).unwrap_or_else(|e| panic!("{profile} services::validate: {e}"));
        assertions::limits(&cfg).unwrap_or_else(|e| panic!("{profile} assertions::limits: {e}"));
        artifacts::validate(&cfg).unwrap_or_else(|e| panic!("{profile} artifacts::validate: {e}"));
        pins::limits(&cfg).unwrap_or_else(|e| panic!("{profile} pins::limits: {e}"));
        let cfg_path = tmp.0.join("clio.toml");
        fs::write(&cfg_path, &materialized).unwrap();
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_clio"))
            .args(["config", "check", "--file"])
            .arg(&cfg_path)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "clio config check failed for {profile}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Validate shipped `clio ship` profiles (default L1-L3 and triple-key opt-in L0).
    for (profile, file) in [
        ("infra-ops", "ship.toml"),
        ("frontier-eval", "ship-l0-opt-in.toml"),
    ] {
        let path = root.join("examples/profiles").join(profile).join(file);
        let raw = fs::read_to_string(&path).unwrap();
        let tmp = TempRoot::new(&format!("ship-{profile}"));
        let materialized = tmp.materialize_secrets(&raw);
        let ship: ShipConfig =
            toml::from_str(&materialized).unwrap_or_else(|e| panic!("parse {profile}/{file}: {e}"));
        ship.check()
            .unwrap_or_else(|e| panic!("check {profile}/{file}: {e}"));
        let ship_path = tmp.0.join(file);
        fs::write(&ship_path, &materialized).unwrap();
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_clio"))
            .args(["ship", "check", "--config"])
            .arg(&ship_path)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "clio ship check failed for {profile}/{file}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Validate shipped `clio exec --policy` profiles.
    for profile in ["infra-ops", "agent-dev"] {
        let path = root
            .join("examples/profiles")
            .join(profile)
            .join("exec-policy.toml");
        let raw = fs::read_to_string(&path).unwrap();
        let policy = ExecPolicy::parse_toml(&raw)
            .unwrap_or_else(|e| panic!("parse {profile}/exec-policy.toml: {e}"));
        assert!(policy.force_redact);
        assert!(!policy.allow_command_source);
    }

    // Validate shipped frontier-eval QueryV1 JSON examples (`plan` and `compare`).
    for file in ["eval-plan.json", "cohort-compare.json"] {
        let path = root.join("examples/profiles/frontier-eval").join(file);
        let raw = fs::read_to_string(&path).unwrap();
        let q: QueryV1 = serde_json::from_str(&raw)
            .unwrap_or_else(|e| panic!("parse frontier-eval/{file}: {e}"));
        q.validate()
            .unwrap_or_else(|e| panic!("validate frontier-eval/{file}: {e}"));
        assert_eq!(q.capture_snapshot, Some(true));
    }
}

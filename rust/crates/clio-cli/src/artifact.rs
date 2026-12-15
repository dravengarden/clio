use anyhow::Result;
use clio_fs::artifacts::{Binding, Limits, Store};
use serde_json::json;
use std::{fs::File, io, path::PathBuf};
#[derive(clap::Args)]
pub struct Args {
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true, default_value = "default")]
    domain: String,
    #[command(subcommand)]
    action: Action,
}
#[derive(clap::Subcommand)]
enum Action {
    Put {
        file: PathBuf,
        #[arg(long, default_value = "application/octet-stream")]
        media_type: String,
    },
    Manifest {
        file: PathBuf,
        #[arg(long)]
        append_rollup: bool,
    },
    Get {
        id: String,
    },
    Inspect {
        id: String,
    },
    Redact {
        id: String,
    },
    Ref {
        ref_id: String,
        #[arg(long, requires = "expires_ms", required_unless_present = "delete")]
        artifact_id: Option<String>,
        #[arg(long)]
        expires_ms: Option<u64>,
        #[arg(long, conflicts_with = "artifact_id")]
        delete: bool,
    },
    Gc,
}
pub fn run(args: Args) -> Result<()> {
    let mut store = Store::open(
        &args
            .data_dir
            .ok_or_else(|| anyhow::anyhow!("--data-dir required"))?,
        Limits::default(),
    )?;
    let n = &args.domain;
    let result = match args.action {
        Action::Put { file, media_type } => {
            let mut f = store.upload()?;
            io::copy(&mut File::open(file)?, &mut f)?;
            let digest = f.sha256();
            json!(store.put(n, f, &media_type, &digest, 300_000)?)
        }
        Action::Manifest {
            file,
            append_rollup,
        } => json!(store.manifest(
            n,
            serde_json::from_reader(File::open(file)?)?,
            append_rollup,
            300_000
        )?),
        Action::Get { id } => {
            io::copy(&mut store.get(n, &id)?.body, &mut io::stdout().lock())?;
            return Ok(());
        }
        Action::Inspect { id } => json!(store.get(n, &id)?.descriptor),
        Action::Redact { id } => store.redact(n, &id)?,
        Action::Ref {
            ref_id,
            artifact_id,
            expires_ms,
            delete,
        } => {
            if let Some(artifact_id) = artifact_id {
                store.bind(
                    n,
                    Binding {
                        ref_id,
                        artifact_id,
                        expires_ms: expires_ms.unwrap_or_default(),
                    },
                )?;
            } else {
                store.unbind(n, &ref_id)?;
            }
            json!({"bound":!delete})
        }
        Action::Gc => store.gc(n)?,
    };
    println!("{result}");
    Ok(())
}

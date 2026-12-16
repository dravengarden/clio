use clap::{Args, Subcommand};
use std::path::PathBuf;
#[derive(Args)]
pub struct Options {
    #[arg(long)]
    meta_state_dir: Option<PathBuf>,
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    json: bool,
}
#[derive(Subcommand)]
pub enum Action {
    Check(Options),
    Status(Options),
    Drain {
        #[command(flatten)]
        options: Options,
        #[arg(long)]
        once: bool,
    },
    Run(Options),
}
pub fn run(action: &Action) -> anyhow::Result<()> {
    let options = match action {
        Action::Check(o)
        | Action::Status(o)
        | Action::Run(o)
        | Action::Drain { options: o, .. } => o,
    };
    let cfg: vela_spool::ShipConfig = toml::from_str(&std::fs::read_to_string(&options.config)?)?;
    if matches!(action, Action::Run(_) | Action::Drain { .. })
        && let Some(root) = &options.meta_state_dir
    {
        let mut excluded = vec![cfg.spool_dir.as_path()];
        excluded.extend(cfg.data_dir.as_deref());
        vela_meta::start(root, vela_meta::Role::Ship, &excluded)?;
    }
    let result = match action {
        Action::Check(_) => serde_json::to_value(cfg.check()?)?,
        Action::Status(_) => serde_json::to_value(cfg.status()?)?,
        Action::Drain { once, .. } => serde_json::to_value(cfg.drain(*once, false)?)?,
        Action::Run(_) => serde_json::to_value(cfg.drain(false, true)?)?,
    };
    if options.json {
        println!("{result}");
    } else {
        println!("{result:#}");
    }
    Ok(())
}

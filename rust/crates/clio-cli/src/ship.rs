use clap::{Args, Subcommand};
use std::path::PathBuf;
#[derive(Args)]
pub struct Options {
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
    let cfg: clio_spool::ShipConfig = toml::from_str(&std::fs::read_to_string(&options.config)?)?;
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

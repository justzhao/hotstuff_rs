mod config;
mod keys;
mod network;
mod node;
mod node_logging;
mod node_status;
mod number_app;
mod block_http;
mod status_http;
mod storage;
mod transfer_cli;
mod block_query;

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "hotstuff-node")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 生成或读取密钥
    Keygen {
        #[arg(long, default_value = "./keys/node.key")]
        out: PathBuf,
    },
    /// 从配置文件启动节点
    Run {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        tx_file: Option<PathBuf>,
    },
    SignTransfer(transfer_cli::SignTransferArgs),
}

//cargo run -p hotstuff-node -- run --config ./node0.toml

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Hello, block chain world!");

    match Cli::parse().command {
        Commands::Keygen { out } => keys::keygen(&out)?,
        Commands::Run { config, tx_file } => node::run(&config, tx_file.as_deref()).await?,
        Commands::SignTransfer(args) => transfer_cli::sign_transfer(args)?,
    }

    Ok(())
}

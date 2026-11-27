mod config; 

use config::Config;

use clap::{Parser, Subcommand};
use ed25519_dalek::SigningKey;
use rand_core::OsRng;

#[derive(Parser)]
#[command(name = "hotstuff-node")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 生成密钥，目前输出字节数组
    Keygen,

    /// 打印节点配置
    Run(Config),
}


fn main() {
    println!("Hello, world!");
    let cli = Cli::parse();

    match cli.command {
        Commands::Keygen => {
            let key = SigningKey::generate(&mut OsRng);

            println!("private_key: {:?}", key.to_bytes());
            println!("public_key: {:?}", key.verifying_key().to_bytes());
        }
        Commands::Run(config) => {
            println!("{config:#?}");
        }
    }
}

use clap::Args;

#[derive(Debug, Args)]
pub struct Config {
    #[arg(long, default_value = "local-test")]
    pub chain_id: String,

    #[arg(long, default_value = "127.0.0.1:9000")]
    pub listen: String,

    #[arg(long, default_value = "127.0.0.1:8000")]
    pub http_api: String,

    #[arg(long, default_value = "./data")]
    pub data_dir: String,

    #[arg(long, default_value = "./keys/node.key")]
    pub keypair_path: String,

    #[arg(long, value_delimiter = ',')]
    pub peers: Vec<String>,
}
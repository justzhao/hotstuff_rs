use std::{fs, path::{Path, PathBuf}};

use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub chain_id: String,
    pub listen: String,
    pub http_api: String,
    pub data_dir: PathBuf,
    pub keypair_path: PathBuf,

    #[serde(default)]
    pub peers: Vec<PeerConfig>,

    pub validators: Vec<ValidatorConfig>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerConfig {
    pub public_key: String,
    pub address: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidatorConfig {
    pub public_key: String,
    pub power: u64,
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, Box<dyn std::error::Error>> {
        let text = fs::read_to_string(path)?;
        let config = toml::from_str(&text)?;
        Ok(config)
    }
}
use std::{
    collections::HashMap,
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::VerifyingKey;
use hotstuff_block_rs::types::{
    data_types::{ChainID, Power},
    validator_set::ValidatorSet,
};

use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub chain_id: String,
    pub listen: String,
    pub http_api: String,
    pub data_dir: PathBuf,
    pub keypair_path: PathBuf,

    pub log_dir: Option<PathBuf>,

    #[serde(default)]
    pub peers: Vec<PeerConfig>,

    pub validators: Vec<ValidatorConfig>,

    #[serde(default)]
    pub genesis_balances: Vec<GenesisBalanceConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenesisBalanceConfig {
    pub account: String,
    pub balance: u64,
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

    pub(crate) fn consensus_chain_id(&self) -> io::Result<ChainID> {
        match self.chain_id.as_str() {
            "local-test" => Ok(ChainID::new(1)),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("未配置链 {other} 对应的共识 ChainID"),
            )),
        }
    }

    pub(crate) fn validator_set(&self) -> Result<ValidatorSet, Box<dyn std::error::Error>> {
        if self.validators.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "validators 不能为空").into());
        }

        let mut validators = ValidatorSet::new();
        let mut seen = std::collections::HashSet::new();

        for validator in &self.validators {
            if validator.power == 0 {
                return Err(
                    io::Error::new(io::ErrorKind::InvalidInput, "验证者 power 必须大于 0").into(),
                );
            }

            let bytes = STANDARD.decode(&validator.public_key)?;
            let bytes: [u8; 32] = bytes.try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "验证者公钥必须是 32 字节")
            })?;

            let public_key = VerifyingKey::from_bytes(&bytes)?;

            if !seen.insert(bytes) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "validators 中存在重复公钥",
                )
                .into());
            }

            validators.put(&public_key, Power::new(validator.power));
        }

        Ok(validators)
    }

    pub(crate) fn peer_addresses(
        &self,
    ) -> Result<HashMap<VerifyingKey, SocketAddr>, Box<dyn std::error::Error>> {
        let mut addresses = HashMap::new();

        for peer in &self.peers {
            // base64 文本 → 32 字节公钥。
            let bytes = STANDARD.decode(&peer.public_key)?;
            let bytes: [u8; 32] = bytes.try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "peer 公钥必须是 32 字节")
            })?;

            let public_key = VerifyingKey::from_bytes(&bytes)?;

            // 例如 "127.0.0.1:9001" → SocketAddr。
            let address: SocketAddr = peer.address.parse()?;

            if addresses.insert(public_key, address).is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("peers 中存在重复公钥：{}", peer.public_key),
                )
                .into());
            }
        }

        Ok(addresses)
    }
}

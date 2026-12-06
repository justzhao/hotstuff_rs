mod config;
mod storage; 
mod network;
mod number_app;

use config::Config;
use storage::RocksStore;
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use number_app::NumberApp;


use hotstuff_block_rs::types::validator_set::{
    ValidatorSet,
    ValidatorSetState,
};
use hotstuff_block_rs::networking::messages::Message;

use ed25519_dalek::VerifyingKey;
use hotstuff_block_rs::{
    events::CommitBlockEvent,
    replica::{Configuration, ReplicaSpec},
    types::data_types::{BufferSize, ChainID, EpochLength},
    block_tree::pluggables::KVGet,
    types::{
        data_types::Power,
        update_sets::AppStateUpdates,
    },
};

use std::{
    collections::HashMap,
    net::SocketAddr,
};


use base64::{engine::general_purpose::STANDARD, Engine};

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
    /// 生成或读取密钥
    Keygen {
        #[arg(long, default_value = "./keys/node.key")]
        out: PathBuf,
    },

    /// 从文件加载并打印配置
    Run {
        #[arg(long)]
        config: PathBuf,
    },
}

#[tokio::main]
async  fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Hello, block chain world!");
    let cli = Cli::parse();

    match cli.command {
        Commands::Keygen { out } => {
            let key = match fs::read(&out) {
                Ok(bytes) => {
                    let secret: [u8; 32] = bytes.try_into().map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "私钥文件格式错误：应为 32 字节",
                        )
                    })?;
        
                    println!("使用已有私钥：{}", out.display());
                    SigningKey::from_bytes(&secret)
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    if let Some(parent) = out.parent() {
                        if !parent.as_os_str().is_empty() {
                            fs::create_dir_all(parent)?;
                        }
                    }
        
                    let key = SigningKey::generate(&mut OsRng);
        
                    let mut options = OpenOptions::new();
                    options.write(true).create_new(true);
        
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::OpenOptionsExt;
                        options.mode(0o600);
                    }
        
                    let mut file = options.open(&out)?;
                    file.write_all(&key.to_bytes())?;
                    file.sync_all()?;
        
                    println!("新私钥已保存至：{}", out.display());
                    key
                }
                Err(error) => return Err(error.into()),
            };
        
            println!(
                "public_key: {}",
                STANDARD.encode(key.verifying_key().to_bytes())
            );
        }
    
        Commands::Run { config: path } => {
            let config = Config::load(&path)?;

            let consensus_chain_id = match config.chain_id.as_str() {
                "local-test" => ChainID::new(1),
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("未配置链 {other} 对应的共识 ChainID"),
                    )
                    .into());
                }
            };

            let signing_key = load_signing_key(&config.keypair_path)?;

            println!(
                "节点公钥：{}",
                STANDARD.encode(signing_key.verifying_key().to_bytes())
            );


            let identity = network::identity_from_signing_key(&signing_key)?;
            let local_peer_id = identity.public().to_peer_id();

            println!("本机 PeerId：{local_peer_id}");


            let peer_addresses= build_peer_addresses(&config)?;

            for(public_key,address ) in &peer_addresses{

                println!(
                    "peer：{} -> {}",
                    STANDARD.encode(public_key.to_bytes()),
                    address
                );
            }
            let validators = build_validator_set(&config)?;
        
            let store = RocksStore::open(&config.data_dir)?;
        
            if store.is_empty()? {
                let initial_app_state = AppStateUpdates::new();
        
                let initial_validator_set_state = ValidatorSetState::new(
                    validators.clone(),
                    validators,
                    None,
                    true,
                );
        
                store.initialize_for_chain(
                    &config.chain_id,
                    initial_app_state,
                    initial_validator_set_state,
                )?;
        
                println!("区块树初始化完成");
            } else {

                match store.stored_chain_id()? {
                    Some(saved) if saved == config.chain_id => {}
                    Some(saved) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!(
                                "chain_id 不匹配：数据库为 {saved}，配置为 {}",
                                config.chain_id
                            ),
                        ).into());
                    }
                    None => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "已有数据库缺少 chain_id，需要明确迁移或使用新的数据目录",
                        ).into());
                    }
                }
                
            


                // 验证必要状态可以读取；出错时停止，不重新初始化。
                store.validator_set_state().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("读取验证者状态失败：{error:?}"),
                    )
                })?;
                
                store.locked_pc().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("读取锁定证书失败：{error:?}"),
                    )
                })?;
                
                store.highest_view_entered().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("读取最高视图失败：{error:?}"),
                    )
                })?;
                
                store.highest_pc().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("读取最高阶段证书失败：{error:?}"),
                    )
                })?;
        
                println!("已打开现有区块树，跳过初始化");
            }

            let listen: SocketAddr = config.listen.parse()?;
            let (handle, runner) = network::prepare(identity, listen, peer_addresses);

            let tx_queue = Arc::new(Mutex::new(Vec::new()));
            let app = NumberApp::new(tx_queue.clone());

            let configuration = Configuration::builder()
                .me(signing_key)
                .chain_id(consensus_chain_id)
                .block_sync_request_limit(10)
                .block_sync_server_advertise_time(Duration::from_secs(10))
                .block_sync_response_timeout(Duration::from_secs(3))
                .block_sync_blacklist_expiry_time(Duration::from_secs(10))
                .block_sync_trigger_min_view_difference(2)
                .block_sync_trigger_timeout(Duration::from_secs(60))
                .progress_msg_buffer_capacity(BufferSize::new(1024 * 1024))
                .epoch_length(EpochLength::new(50))
                .max_view_time(Duration::from_secs(2))
                .log_events(false)
                .build();

            let replica = ReplicaSpec::builder()
                .app(app)
                .network(handle)
                .kv_store(store)
                .configuration(configuration)
                .on_commit_block(|event: &CommitBlockEvent| {
                    println!("已提交区块：{}", STANDARD.encode(event.block.bytes()));
                })
                .build()
                .start();

            let network_result = runner.run().await;
            drop(replica);
            network_result?;
        }
    }
    Ok(())
}


fn build_validator_set(
    config: &Config,
) -> Result<ValidatorSet, Box<dyn std::error::Error>> {
    if config.validators.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "validators 不能为空",
        ).into());
    }

    let mut validators = ValidatorSet::new();
    let mut seen = std::collections::HashSet::new();

    for validator in &config.validators {
        if validator.power == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "验证者 power 必须大于 0",
            ).into());
        }

        let bytes = STANDARD.decode(&validator.public_key)?;
        let bytes: [u8; 32] = bytes.try_into().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "验证者公钥必须是 32 字节",
            )
        })?;

        let public_key = VerifyingKey::from_bytes(&bytes)?;

        if !seen.insert(bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "validators 中存在重复公钥",
            ).into());
        }

        validators.put(&public_key, Power::new(validator.power));
    }

    Ok(validators)
}


fn load_signing_key(
    path: &std::path::Path,
) -> Result<SigningKey, Box<dyn std::error::Error>> {
    let bytes = fs::read(path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("读取私钥文件 {} 失败：{error}", path.display()),
        )
    })?;

    let secret: [u8; 32] = bytes.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("私钥文件 {} 必须为 32 字节", path.display()),
        )
    })?;

    Ok(SigningKey::from_bytes(&secret))
}

fn build_peer_addresses(
    config: &Config,
) -> Result<HashMap<VerifyingKey, SocketAddr>, Box<dyn std::error::Error>> {
    let mut addresses = HashMap::new();

    for peer in &config.peers {
        // base64 文本 → 32 字节公钥。
        let bytes = STANDARD.decode(&peer.public_key)?;
        let bytes: [u8; 32] = bytes.try_into().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer 公钥必须是 32 字节",
            )
        })?;

        let public_key = VerifyingKey::from_bytes(&bytes)?;

        // 例如 "127.0.0.1:9001" → SocketAddr。
        let address: SocketAddr = peer.address.parse()?;

        if addresses.insert(public_key, address).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("peers 中存在重复公钥：{}", peer.public_key),
            ).into());
        }
    }

    Ok(addresses)
}

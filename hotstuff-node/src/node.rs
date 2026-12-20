use std::{
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::SigningKey;
use hotstuff_block_rs::{
    block_tree::pluggables::KVGet,
    events::CommitBlockEvent,
    replica::{Configuration, ReplicaSpec},
    types::{
        data_types::{BufferSize, ChainID, EpochLength},
        validator_set::ValidatorSetState,
    },
};

use crate::{
    config::Config,
    keys::load_signing_key,
    network,
    number_app::{NumberApp, Tx},
    status_http::{self, StatusState},
    storage::RocksStore,
    transfer_cli::load_signed_transfer,
};

pub(crate) async fn run(
    config_path: &Path,
    tx_file: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(config_path)?;
    crate::node_logging::init(config.log_dir.as_deref())?;
    let chain_id = config.consensus_chain_id()?;
    let signing_key = load_signing_key(&config.keypair_path)?;
    let local_public_key = signing_key.verifying_key();
    log::info!("节点公钥：{}", STANDARD.encode(local_public_key.to_bytes()));

    let identity = network::identity_from_signing_key(&signing_key)?;
    let local_peer_id = identity.public().to_peer_id();
    log::info!("本机 PeerId：{local_peer_id}");

    let peer_addresses = config.peer_addresses()?;
    for (public_key, address) in &peer_addresses {
        log::info!(
            "peer：{} -> {address}",
            STANDARD.encode(public_key.to_bytes())
        );
    }
    let store = open_chain_store(&config)?;

    let listen: SocketAddr = config.listen.parse()?;
    let (handle, runner) = network::prepare(identity, listen, peer_addresses);
    let status = StatusState {
        store: store.clone(),
        local_public_key,
        peer_id: local_peer_id.to_string(),
        peer_count_rx: runner.peer_count_receiver(),
    };
    let tx_queue = Arc::new(Mutex::new(startup_transactions(tx_file)?));
    let app = NumberApp::new(Arc::clone(&tx_queue));
    let on_commit = commit_handler(store.clone(), tx_queue);

    let replica = ReplicaSpec::builder()
        .app(app)
        .network(handle)
        .kv_store(store)
        .configuration(consensus_configuration(
            signing_key,
            chain_id,
            config.log_dir.is_some(),
        ))
        .on_commit_block(on_commit)
        .build()
        .start();

    let result = tokio::select! {
        result = runner.run() => result,
        result = status_http::serve(&config.http_api, status) => {
            result.map_err(Into::into)
        }
    };

    drop(replica);
    if let Err(error) = &result {
        log::error!("节点运行失败：{error}");
    }
    result
}

fn open_chain_store(config: &Config) -> Result<RocksStore, Box<dyn std::error::Error>> {
    let validators = config.validator_set()?;
    let store = RocksStore::open(&config.data_dir)?;

    if store.is_empty()? {
        let initial_app_state = NumberApp::genesis_app_state(&config.genesis_balances)?;
        let validator_state = ValidatorSetState::new(validators.clone(), validators, None, true);

        store.initialize_for_chain(&config.chain_id, initial_app_state, validator_state)?;
        log::info!("区块树初始化完成");
        return Ok(store);
    }

    match store.stored_chain_id()? {
        Some(saved) if saved == config.chain_id => {}
        Some(saved) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "chain_id 不匹配：数据库为 {saved}，配置为 {}",
                    config.chain_id
                ),
            )
            .into());
        }
        None => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "已有数据库缺少 chain_id，需要明确迁移或使用新的数据目录",
            )
            .into());
        }
    }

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

    log::info!("已打开现有区块树，跳过初始化");
    Ok(store)
}

fn startup_transactions(tx_file: Option<&Path>) -> io::Result<Vec<Tx>> {
    let mut transactions = Vec::new();

    if let Some(path) = tx_file {
        transactions.push(load_signed_transfer(path)?);
        log::info!("已将转账加入队列：{}", path.display());
    }

    if std::env::var_os("HOTSTUFF_TEST_INCREMENT").is_some() {
        transactions.push(Tx::new_increment()?);
    }

    Ok(transactions)
}

fn consensus_configuration(
    signing_key: SigningKey,
    chain_id: ChainID,
    log_events: bool,
) -> Configuration {
    Configuration::builder()
        .me(signing_key)
        .chain_id(chain_id)
        .block_sync_request_limit(10)
        .block_sync_server_advertise_time(Duration::from_secs(10))
        .block_sync_response_timeout(Duration::from_secs(3))
        .block_sync_blacklist_expiry_time(Duration::from_secs(10))
        .block_sync_trigger_min_view_difference(2)
        .block_sync_trigger_timeout(Duration::from_secs(60))
        .progress_msg_buffer_capacity(BufferSize::new(1024 * 1024))
        .epoch_length(EpochLength::new(50))
        .max_view_time(Duration::from_secs(2))
        .log_events(log_events)
        .build()
}

fn commit_handler(store: RocksStore, tx_queue: Arc<Mutex<Vec<Tx>>>) -> impl Fn(&CommitBlockEvent) {
    let last_logged_number = Mutex::new(None::<u32>);

    move |event| {
        match NumberApp::committed_number(&store) {
            Ok(number) => {
                let mut last = last_logged_number.lock().expect("计数日志锁已损坏");

                if *last != Some(number) {
                    let hash = STANDARD.encode(event.block.bytes());
                    log::info!("已提交计数更新为 {number}，区块：{hash}");
                    *last = Some(number);
                }
            }
            Err(error) => log::error!("读取已提交计数失败：{error}"),
        }

        match NumberApp::remove_committed_transactions(&store, &tx_queue) {
            Ok(removed) if removed > 0 => {
                log::info!("从队列移除了 {removed} 笔已提交交易");
            }
            Ok(_) => {}
            Err(error) => log::error!("清理已提交交易失败：{error}"),
        }
    }
}

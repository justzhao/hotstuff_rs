use std::path::Path;
use std::path::PathBuf;

use hotstuff_block_rs::block_tree::pluggables::KVGet;

use base64::{engine::general_purpose::STANDARD, Engine};
use borsh::BorshSerialize;

use super::{NumberApp, Tx};
use crate::{storage::RocksStore, transfer_cli};

#[test]
#[ignore = "手动查询本地节点的数据库副本"]
fn inspect_committed_transfer() -> Result<(), Box<dyn std::error::Error>> {
 
        let data_dir = std::env::var_os("HOTSTUFF_QUERY_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../data/node0")
        });

    assert!(
        data_dir.join("block_tree/CURRENT").is_file(),
        "找不到现有数据库：{}",
        data_dir.display(),
    );

    let store = RocksStore::open(&data_dir)?;

    let tip_hash = store
        .highest_committed_block()
        .map_err(|error| std::io::Error::other(format!("查询最高已提交区块失败：{error:?}")))?
        .expect("数据库里还没有已提交区块");

    let tip_height = store
        .block_height(&tip_hash)
        .map_err(|error| std::io::Error::other(format!("查询区块高度失败：{error:?}")))?
        .expect("最高已提交区块缺少高度");

        println!("数据库 {}", data_dir.display());
        println!("最高已提交高度 {tip_height}");


    let tx_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../alice-to-bob.tx");
    
    let signed_tx = transfer_cli::load_signed_transfer(&tx_path)?;

    assert!(
        NumberApp::is_transaction_committed(&store, &signed_tx),
        "数据库里没有这笔交易的已提交执行标记"
    );

    let height = 0;
    let (hash, transactions) = NumberApp::committed_block_transactions(&store, height)?
        .expect("高度 0 没有已提交区块");

    let execution_key = signed_tx.execution_key();
    let block_tx = transactions
        .into_iter()
        .find(|tx| tx.execution_key() == execution_key)
        .expect("这个区块里没有找到这笔交易");

    assert_eq!(block_tx.try_to_vec()?, signed_tx.try_to_vec()?);

    let Tx::Transfer { id, from, to, amount, .. } = block_tx else {
        panic!("区块里的交易应为转账");
    };

    println!("区块高度 {height}，哈希 {}", STANDARD.encode(hash.bytes()));
    println!("交易 ID {}，转账金额 {amount}", STANDARD.encode(id));
    println!(
        "当前已提交余额：Alice {}，Bob {}",
        NumberApp::committed_balance(&store, &from)?,
        NumberApp::committed_balance(&store, &to)?,
    );

    Ok(())
}
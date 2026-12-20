use std::io;

use hotstuff_block_rs::{
    block_tree::pluggables::{KVGet, KVStore},
    types::data_types::{BlockHeight, CryptoHash},
};

use crate::storage::RocksStore;

pub(crate) fn recent_committed_blocks(
    store: &RocksStore,
    limit: usize,
) -> io::Result<Vec<(u64, CryptoHash)>> {
    let snapshot = store.snapshot();
    let db_error = |error| io::Error::other(format!("读取区块索引失败：{error:?}"));

    let Some(tip_hash) = snapshot.highest_committed_block().map_err(db_error)? else {
        return Ok(Vec::new());
    };

    let tip_height = snapshot
        .block_height(&tip_hash)
        .map_err(db_error)?
        .ok_or_else(|| io::Error::other("最高已提交区块缺少高度"))?
        .int();

    let mut blocks = Vec::new();

    for height in (0..=tip_height).rev().take(limit) {
        let hash = snapshot
            .block_at_height(BlockHeight::new(height))
            .map_err(db_error)?
            .ok_or_else(|| io::Error::other(format!("缺少高度 {height} 的已提交区块索引")))?;

        blocks.push((height, hash));
    }

    Ok(blocks)
}
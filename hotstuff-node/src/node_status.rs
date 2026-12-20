use ed25519_dalek::VerifyingKey;
use hotstuff_block_rs::block_tree::pluggables::{KVGet, KVGetError, KVStore};
use serde::Serialize;

use crate::storage::RocksStore;

#[derive(Debug, Serialize)]
pub(crate) struct ChainStatus {
    pub(crate) highest_committed_height: Option<u64>,
    pub(crate) view: u64,
    pub(crate) is_validator: bool,
}

pub(crate) fn read_chain_status(
    store: &RocksStore,
    local_public_key: &VerifyingKey,
) -> Result<ChainStatus, KVGetError> {
    let snapshot = store.snapshot();

    let highest_committed_height = match snapshot.highest_committed_block()? {
        Some(hash) => snapshot.block_height(&hash)?.map(|height| height.int()),
        None => None,
    };

    let view = snapshot.highest_view_entered()?.int();
    let validators = snapshot.validator_set_state()?;
    let is_validator = validators
        .committed_validator_set()
        .contains(local_public_key)
        || (!validators.update_decided()
            && validators.previous_validator_set().contains(local_public_key));

    Ok(ChainStatus {
        highest_committed_height,
        view,
        is_validator,
    })
}
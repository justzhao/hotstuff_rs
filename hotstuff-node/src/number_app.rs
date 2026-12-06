use std::sync::{Arc, Mutex};

use std::io;

use hotstuff_block_rs::{
    app::{ProduceBlockRequest, ProduceBlockResponse,ValidateBlockRequest,ValidateBlockResponse,App},
    types::{
        crypto_primitives::{CryptoHasher, Digest},
        data_types::{CryptoHash, Data, Datum},
        update_sets::AppStateUpdates,
    },
};

use crate::storage::RocksStore;

const NUMBER_KEY: &[u8] = b"number_app/number";
const MAX_TXS_PER_BLOCK: usize = 128;

use borsh::{BorshDeserialize, BorshSerialize};



#[derive(Clone, BorshSerialize, BorshDeserialize)]
pub(crate) enum Tx {
    Increment,
}

pub(crate) struct NumberApp {
    tx_queue: Arc<Mutex<Vec<Tx>>>,
}

impl NumberApp {
    pub(crate) fn new(tx_queue: Arc<Mutex<Vec<Tx>>>) -> Self {
        Self { tx_queue }
    }

    pub(crate) fn build_proposal(
        &self,
        request: ProduceBlockRequest<'_, RocksStore>,
    ) -> io::Result<ProduceBlockResponse> {
        let current = match request.block_tree().app_state(NUMBER_KEY) {
            None => 0,
            Some(bytes) => {
                let bytes: [u8; 4] = bytes.try_into().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "计数器状态应为 4 字节")
                })?;
                u32::from_le_bytes(bytes)
            }
        };
    
        let transactions: Vec<Tx> = {
            let queue = self.tx_queue.lock()
                .map_err(|_| io::Error::other("交易队列锁已损坏"))?;
            queue.iter().take(MAX_TXS_PER_BLOCK).cloned().collect()
        };
    
        let next = execute_transactions(current, &transactions)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "计数器溢出"))?;
    
        let payload = encode_transactions(&transactions)?;
        let mut hasher = CryptoHasher::new();
        hasher.update(&payload);
    
        let app_state_updates = if transactions.is_empty() {
            None
        } else {
            let mut updates = AppStateUpdates::new();
            updates.insert(NUMBER_KEY.to_vec(), next.to_le_bytes().to_vec());
            Some(updates)
        };
    
        Ok(ProduceBlockResponse {
            data_hash: CryptoHash::new(hasher.finalize().into()),
            data: Data::new(vec![Datum::new(payload)]),
            app_state_updates,
            validator_set_updates: None,
        })
    }



    pub(crate) fn validate_proposal(
        &self,
        request: ValidateBlockRequest<'_, '_, RocksStore>,
    ) -> ValidateBlockResponse {
        let block = request.proposed_block();
    
        // build_proposal 把整批交易包在一条 Datum 里。
        let [datum] = block.data.vec().as_slice() else {
            return ValidateBlockResponse::Invalid;
        };
    
        let payload = datum.bytes();
    
        let mut hasher = CryptoHasher::new();
        hasher.update(payload);
        let expected_hash = CryptoHash::new(hasher.finalize().into());
    
        if block.data_hash != expected_hash {
            return ValidateBlockResponse::Invalid;
        }
    
        let Ok(transactions) = decode_transactions(payload) else {
            return ValidateBlockResponse::Invalid;
        };
    
        let current = match request.block_tree().app_state(NUMBER_KEY) {
            None => 0,
            Some(bytes) => {
                let Ok(bytes) = <[u8; 4]>::try_from(bytes) else {
                    return ValidateBlockResponse::Invalid;
                };
                u32::from_le_bytes(bytes)
            }
        };
    
        let Some(next) = execute_transactions(current, &transactions) else {
            return ValidateBlockResponse::Invalid;
        };
    
        let app_state_updates = if transactions.is_empty() {
            None
        } else {
            let mut updates = AppStateUpdates::new();
            updates.insert(NUMBER_KEY.to_vec(), next.to_le_bytes().to_vec());
            Some(updates)
        };
    
        ValidateBlockResponse::Valid {
            app_state_updates,
            validator_set_updates: None,
        }
    }
}




impl App<RocksStore> for NumberApp {
    fn produce_block(
        &mut self,
        request: ProduceBlockRequest<'_, RocksStore>,
    ) -> ProduceBlockResponse {
        self.build_proposal(request)
            .expect("NumberApp 构造区块提案失败")
    }

    fn validate_block(
        &mut self,
        request: ValidateBlockRequest<'_, '_, RocksStore>,
    ) -> ValidateBlockResponse {
        self.validate_proposal(request)
    }

    fn validate_block_for_sync(
        &mut self,
        request: ValidateBlockRequest<'_, '_, RocksStore>,
    ) -> ValidateBlockResponse {
        self.validate_proposal(request)
    }
}
fn execute_transactions(mut number: u32, transactions: &[Tx]) -> Option<u32> {
    for tx in transactions {
        number = match tx {
            Tx::Increment => number.checked_add(1)?,
        };
    }

    Some(number)
}



fn encode_transactions(transactions: &[Tx]) -> io::Result<Vec<u8>> {
    if transactions.len() > MAX_TXS_PER_BLOCK {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "区块交易数量超过上限",
        ));
    }

    transactions.try_to_vec()
}

fn decode_transactions(mut payload: &[u8]) -> io::Result<Vec<Tx>> {
    let count = u32::deserialize(&mut payload)? as usize;

    if count > MAX_TXS_PER_BLOCK {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "区块交易数量超过上限",
        ));
    }

    let mut transactions = Vec::with_capacity(count);
    for _ in 0..count {
        transactions.push(Tx::deserialize(&mut payload)?);
    }

    if !payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "交易列表后有多余字节",
        ));
    }

    Ok(transactions)
}
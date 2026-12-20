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

use rand_core::{OsRng, RngCore};


type AccountId = [u8; 32];


#[derive(Clone, BorshSerialize, BorshDeserialize)]
pub(crate) enum Tx {
    Increment { id: [u8; 32] },
    Transfer {
        id: [u8; 32],
        from: AccountId,
        to: AccountId,
        amount: u64,
        signature: [u8; 64],
    },
}



impl Tx {
    pub(crate) fn new_transfer(
        sender: &ed25519_dalek::SigningKey,
        to: [u8; 32],
        amount: u64,
    ) -> io::Result<Self> {
        use ed25519_dalek::Signer;
    
        let mut id = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut id)
            .map_err(|error| io::Error::other(error.to_string()))?;
    
        let from = sender.verifying_key().to_bytes();
        let message = transfer_signing_bytes(&id, &from, &to, amount);
    
        Ok(Self::Transfer {
            id,
            from,
            to,
            amount,
            signature: sender.sign(&message).to_bytes(),
        })
    }

   

    pub(crate) fn new_increment() -> io::Result<Self> {
        let mut id = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut id)
            .map_err(|error| io::Error::other(error.to_string()))?;

        Ok(Self::Increment { id })
    }

    fn execution_key(&self) -> Vec<u8> {
        match self {
            Self::Increment { id } => executed_key(id),
            Self::Transfer { from, id, .. } => {
                let mut key = b"number_app/executed_transfer/".to_vec();
                key.extend_from_slice(from);
                key.extend_from_slice(id);
                key
            }
        }
    }
}

pub(crate) struct NumberApp {
    tx_queue: Arc<Mutex<Vec<Tx>>>,
}

impl NumberApp {

    pub(crate) fn genesis_app_state(
        balances: &[crate::config::GenesisBalanceConfig],
    ) -> io::Result<AppStateUpdates> {
        use base64::{engine::general_purpose::STANDARD, Engine};
    
        let mut updates = AppStateUpdates::new();
    
        for entry in balances {
            let bytes = STANDARD.decode(&entry.account)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
            let account: AccountId = bytes.try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "账户公钥应为 32 字节")
            })?;
    
            let key = balance_key(&account);
            if updates.get_insert(&key).is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "创世余额里有重复账户",
                ));
            }
    
            updates.insert(key, entry.balance.to_le_bytes().to_vec());
        }
    
        Ok(updates)
    }

    pub(crate) fn is_transaction_committed(store: &RocksStore, tx: &Tx) -> bool {
        use hotstuff_block_rs::block_tree::pluggables::KVGet;
    
        store.committed_app_state(&tx.execution_key()).is_some()
    }
    
    pub(crate) fn committed_block_transactions(
        store: &RocksStore,
        height: u64,
    ) -> io::Result<Option<(CryptoHash, Vec<Tx>)>> {
        use hotstuff_block_rs::{
            block_tree::pluggables::KVGet,
            types::data_types::BlockHeight,
        };
    
        let Some(hash) = store
            .block_at_height(BlockHeight::new(height))
            .map_err(|error| io::Error::other(format!("查询区块失败：{error:?}")))?
        else {
            return Ok(None);
        };
    
        let data = store
            .block_data(&hash)
            .map_err(|error| io::Error::other(format!("读取区块正文失败：{error:?}")))?
            .ok_or_else(|| io::Error::other("已提交区块缺少正文"))?;
    
        let [datum] = data.vec().as_slice() else {
            return Err(io::Error::other("区块正文应包含一条 Datum"));
        };
    
        Ok(Some((hash, decode_transactions(datum.bytes())?)))
    }

    
    pub(crate) fn new(tx_queue: Arc<Mutex<Vec<Tx>>>) -> Self {
        Self { tx_queue }
    }

    pub(crate) fn committed_number(store: &RocksStore) -> io::Result<u32> {
        use hotstuff_block_rs::block_tree::pluggables::KVGet;
    
        let Some(bytes) = store.committed_app_state(NUMBER_KEY) else {
            return Ok(0);
        };
    
        let bytes: [u8; 4] = bytes.try_into().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "计数器状态应为 4 字节")
        })?;
    
        Ok(u32::from_le_bytes(bytes))
    }

    pub(crate) fn committed_balance(
        store: &RocksStore,
        account: &[u8; 32],
    ) -> io::Result<u64> {
        use hotstuff_block_rs::block_tree::pluggables::KVGet;
    
        let Some(bytes) = store.committed_app_state(&balance_key(account)) else {
            return Ok(0);
        };
    
        let bytes: [u8; 8] = bytes.try_into().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "余额应为 8 字节")
        })?;
    
        Ok(u64::from_le_bytes(bytes))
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
    
        self.build_proposal_from_state(current, |key| request.block_tree().app_state(key))
    }

    fn build_proposal_from_state(
        &self,
        current: u32,
        read_parent_state: impl Fn(&[u8]) -> Option<Vec<u8>>,
    ) -> io::Result<ProduceBlockResponse> {
        let candidates = self
            .tx_queue
            .lock()
            .map_err(|_| io::Error::other("交易队列锁已损坏"))?
            .clone();
        let (transactions, app_state_updates) = execute_transactions(
            current,
            candidates,
            read_parent_state,
            InvalidTransactionPolicy::Skip,
        )?;
        let payload = encode_transactions(&transactions)?;
        let mut hasher = CryptoHasher::new();
        hasher.update(&payload);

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
    
    
        let app_state_updates = match execute_transactions(
            current,
            transactions,
            |key| request.block_tree().app_state(key),
            InvalidTransactionPolicy::Reject,
        ) {
            Ok((_, updates)) => updates,
            Err(_) => return ValidateBlockResponse::Invalid,
        };

        ValidateBlockResponse::Valid {
            app_state_updates,
            validator_set_updates: None,
        }
    }


    pub(crate) fn remove_committed_transactions(
        store: &RocksStore,
        tx_queue: &Mutex<Vec<Tx>>,
    ) -> io::Result<usize> {
        use hotstuff_block_rs::block_tree::pluggables::KVGet;
    
        let mut queue = tx_queue
            .lock()
            .map_err(|_| io::Error::other("交易队列锁已损坏"))?;
    
        let before = queue.len();
    
        queue.retain(|tx| store.committed_app_state(&tx.execution_key()).is_none());
    
        Ok(before - queue.len())
    }
}



fn balance_key(account: &AccountId) -> Vec<u8> {
    let mut key = b"number_app/balance/".to_vec();
    key.extend_from_slice(account);
    key
}

fn rejected_transaction(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn execute_transfer(
    id: &[u8; 32],
    from: &AccountId,
    to: &AccountId,
    amount: u64,
    signature: &[u8; 64],
    updates: &mut AppStateUpdates,
    read_parent_state: &impl Fn(&[u8]) -> Option<Vec<u8>>,
) -> io::Result<()> {
    use ed25519_dalek::{Signature, VerifyingKey};

    if from == to || amount == 0 {
        return Err(rejected_transaction(
            "转账金额必须大于零，且收付款账户必须不同",
        ));
    }

    // 固定的签名格式。下一步创建交易时也用同一个函数。
    let message = transfer_signing_bytes(id, from, to, amount);
    let public_key = VerifyingKey::from_bytes(from)
        .map_err(|_| rejected_transaction("无效的发送方公钥"))?;

    public_key
        .verify_strict(&message, &Signature::from_bytes(signature))
        .map_err(|_| rejected_transaction("转账签名无效"))?;

    let from_key = balance_key(from);
    let to_key = balance_key(to);

    let read_balance = |key: &Vec<u8>| -> io::Result<u64> {
        // 先看本区块前面的交易有没有改过余额，再查父区块。
        let bytes = updates
            .get_insert(key)
            .cloned()
            .or_else(|| read_parent_state(key));

        match bytes {
            None => Ok(0),
            Some(bytes) => {
                let bytes: [u8; 8] = bytes.try_into().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "余额应为 8 字节")
                })?;
                Ok(u64::from_le_bytes(bytes))
            }
        }
    };

    let from_after = read_balance(&from_key)?
        .checked_sub(amount)
        .ok_or_else(|| rejected_transaction("发送方余额不足"))?;

    let to_after = read_balance(&to_key)?
        .checked_add(amount)
        .ok_or_else(|| rejected_transaction("接收方余额溢出"))?;

    updates.insert(from_key, from_after.to_le_bytes().to_vec());
    updates.insert(to_key, to_after.to_le_bytes().to_vec());

    Ok(())
}

fn transfer_signing_bytes(
    id: &[u8; 32],
    from: &AccountId,
    to: &AccountId,
    amount: u64,
) -> Vec<u8> {
    // 当前项目只启动 local-test，签名也绑定到这条测试链。
    let mut bytes = b"hotstuff-node:local-test:transfer:v1".to_vec();
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(from);
    bytes.extend_from_slice(to);
    bytes.extend_from_slice(&amount.to_le_bytes());
    bytes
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



fn executed_key(id: &[u8; 32]) -> Vec<u8> {
    let mut key = b"number_app/executed/".to_vec();
    key.extend_from_slice(id);
    key
}


enum InvalidTransactionPolicy {
    Skip,
    Reject,
}

fn execute_transactions(
    initial_number: u32,
    transactions: Vec<Tx>,
    read_parent_state: impl Fn(&[u8]) -> Option<Vec<u8>>,
    policy: InvalidTransactionPolicy,
) -> io::Result<(Vec<Tx>, Option<AppStateUpdates>)> {
    let mut number = initial_number;
    let mut updates = AppStateUpdates::new();
    let mut accepted = Vec::new();

    for tx in transactions {
        let key = tx.execution_key();
        let result = if read_parent_state(&key).is_some() || updates.get_insert(&key).is_some() {
            Err(rejected_transaction("交易已经执行过"))
        } else {
            match &tx {
                Tx::Increment { .. } => number
                    .checked_add(1)
                    .map(|next| number = next)
                    .ok_or_else(|| rejected_transaction("计数器溢出")),
                Tx::Transfer {
                    id,
                    from,
                    to,
                    amount,
                    signature,
                } => execute_transfer(
                    id, from, to, *amount, signature, &mut updates, &read_parent_state,
                ),
            }
        };

        if let Err(error) = result {
            if matches!(policy, InvalidTransactionPolicy::Skip)
                && error.kind() == io::ErrorKind::InvalidInput
            {
                continue;
            }
            return Err(error);
        }

        updates.insert(key, vec![1]);
        accepted.push(tx);
        if accepted.len() == MAX_TXS_PER_BLOCK {
            break;
        }
    }

    if number != initial_number {
        updates.insert(NUMBER_KEY.to_vec(), number.to_le_bytes().to_vec());
    }
    let app_state_updates = (!accepted.is_empty()).then_some(updates);
    Ok((accepted, app_state_updates))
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

#[cfg(test)]
mod transfer_tests;


#[cfg(test)]
mod query_tests;

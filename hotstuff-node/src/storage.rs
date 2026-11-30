use std::{path::Path, sync::Arc};

use hotstuff_block_rs::block_tree::pluggables::{
    KVGet, KVStore, WriteBatch,
};
use rocksdb::DB;

const CHAIN_ID_KEY: &[u8] = b"hotstuff-node/meta/chain-id";

#[derive(Clone)]
pub struct RocksStore {
    db: Arc<DB>,
    initial_chain_id: Option<String>,
}

impl RocksStore {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, rocksdb::Error> {
        let path = data_dir.as_ref().join("block_tree");
        let db = DB::open_default(path)?;

        Ok(Self {
            db: Arc::new(db),
            initial_chain_id: None,
        })
    }
    pub fn is_empty(&self) -> Result<bool, rocksdb::Error> {
        let mut iter = self.db.iterator(rocksdb::IteratorMode::Start);
    
        match iter.next() {
            None => Ok(true),
            Some(Ok(_)) => Ok(false),
            Some(Err(error)) => Err(error),
        }
    }

    pub fn initialize_for_chain(
        &self,
        chain_id: &str,
        app_state: hotstuff_block_rs::types::update_sets::AppStateUpdates,
        validator_state:
            hotstuff_block_rs::types::validator_set::ValidatorSetState,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.is_empty()? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "数据库非空，不能重新初始化",
            ).into());
        }
    
        let mut initializing_store = self.clone();
        initializing_store.initial_chain_id = Some(chain_id.to_owned());
    
        hotstuff_block_rs::replica::Replica::initialize(
            initializing_store,
            app_state,
            validator_state,
        );
    
        Ok(())
    }

    pub fn stored_chain_id(
        &self,
    ) -> Result<Option<String>, Box<dyn std::error::Error>> {
        match self.db.get(CHAIN_ID_KEY)? {
            Some(bytes) => {
                let chain_id = String::from_utf8(bytes)?;
                Ok(Some(chain_id))
            }
            None => Ok(None),
        }
    }
}

impl KVGet for RocksStore {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.db
            .get(key)
            .expect("读取 block_tree 数据库失败")
    }
}

pub struct RocksWriteBatch {
    inner: rocksdb::WriteBatch,
}

impl WriteBatch for RocksWriteBatch {
    fn new() -> Self {
        Self {
            inner: rocksdb::WriteBatch::default(),
        }
    }

    fn set(&mut self, key: &[u8], value: &[u8]) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: &[u8]) {
        self.inner.delete(key);
    }
}

pub struct RocksSnapshot<'a> {
    inner: rocksdb::Snapshot<'a>,
}

impl KVGet for RocksSnapshot<'_> {
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner
            .get(key)
            .expect("读取 block_tree 快照失败")
    }
}

impl KVStore for RocksStore {
    type WriteBatch = RocksWriteBatch;
    type Snapshot<'a> = RocksSnapshot<'a>;

    fn write(&mut self, mut wb: Self::WriteBatch) {

          // 初始化状态和链标识进入同一个 RocksDB 批次。
        if let Some(chain_id) = &self.initial_chain_id {
            wb.inner.put(CHAIN_ID_KEY, chain_id.as_bytes());
        }


        let mut options = rocksdb::WriteOptions::default();
        options.set_sync(true);

        self.db
            .write_opt(wb.inner, &options)
            .expect("写入 block_tree 数据库失败");
    }

    fn clear(&mut self) {
        let mut batch = rocksdb::WriteBatch::default();

        for entry in self.db.iterator(rocksdb::IteratorMode::Start) {
            let (key, _) = entry.expect("遍历 block_tree 数据库失败");
            batch.delete(key);
        }

        self.write(RocksWriteBatch { inner: batch });
    }

    fn snapshot<'b>(&'b self) -> Self::Snapshot<'b> {
        RocksSnapshot {
            inner: self.db.snapshot(),
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_then_reopen() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");

        // 第一阶段：打开、写入，然后关闭数据库。
        {
            let mut store = RocksStore::open(dir.path())
                .expect("打开数据库失败");

            let mut batch = RocksWriteBatch::new();
            batch.set(b"hello", b"world");
            store.write(batch);

            assert_eq!(
                store.get(b"hello"),
                Some(b"world".to_vec())
            );
        }

        // 第二阶段：重新打开同一个目录，验证数据还在。
        {
            let store = RocksStore::open(dir.path())
                .expect("重新打开数据库失败");

            assert_eq!(
                store.get(b"hello"),
                Some(b"world".to_vec())
            );

            assert_eq!(store.get(b"missing"), None);
        }
    }

    
    #[test]
    fn batch_last_operation_wins() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = RocksStore::open(dir.path()).unwrap();

        let mut batch = RocksWriteBatch::new();

        // 先写入再删除，最终应该不存在。
        batch.set(b"a", b"one");
        batch.delete(b"a");

        // 先删除再写入，最终应该保留新值。
        batch.delete(b"b");
        batch.set(b"b", b"two");

        store.write(batch);

        assert_eq!(store.get(b"a"), None);
        assert_eq!(store.get(b"b"), Some(b"two".to_vec()));
    }


    #[test]
    fn snapshot_keeps_old_value() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = RocksStore::open(dir.path()).unwrap();

        let mut batch = RocksWriteBatch::new();
        batch.set(b"height", b"100");
        store.write(batch);

        let snapshot = store.snapshot();

        // 克隆句柄，仍然操作同一个数据库。
        let mut writer = store.clone();

        let mut batch = RocksWriteBatch::new();
        batch.set(b"height", b"101");
        writer.write(batch);

        assert_eq!(store.get(b"height"), Some(b"101".to_vec()));
        assert_eq!(snapshot.get(b"height"), Some(b"100".to_vec()));
    }

    #[test]
    fn initialized_state_survives_reopen() {
        use ed25519_dalek::SigningKey;
        use hotstuff_block_rs::{
            types::{
                data_types::Power,
                update_sets::AppStateUpdates,
                validator_set::{ValidatorSet, ValidatorSetState},
            },
        };

        let dir = tempfile::tempdir().unwrap();

        // 固定密钥仅用于测试，不用于真实节点。
        let key = SigningKey::from_bytes(&[1u8; 32]);
        let public_key = key.verifying_key();

        {
            let store = RocksStore::open(dir.path()).unwrap();
            assert_eq!(store.stored_chain_id().unwrap(), None);
            assert!(store.is_empty().unwrap());

            let mut validators = ValidatorSet::new();
            validators.put(&public_key, Power::new(1));

            let state = ValidatorSetState::new(
                validators.clone(),
                validators,
                None,
                true,
            );

            store.initialize_for_chain( 
                "test-chain",
                AppStateUpdates::new(),
                state,
            ).unwrap();
            
            assert_eq!(
                store.stored_chain_id().unwrap(),
                Some("test-chain".to_owned())
            );
            assert!(!store.is_empty().unwrap());
        }

        // 上面的数据库句柄已释放，现在重新打开。
        {
            let store = RocksStore::open(dir.path()).unwrap();

            assert!(!store.is_empty().unwrap());

            assert_eq!(
                store.stored_chain_id().unwrap(),
                Some("test-chain".to_owned())
            );



            // 尝试用另一条链重新初始化，必须失败。
            let validators = store.committed_validator_set().unwrap();

            let replacement_state = ValidatorSetState::new(
                validators.clone(),
                validators,
                None,
                true,
            );

            let result = store.initialize_for_chain(
                "another-chain",
                AppStateUpdates::new(),
                replacement_state,
            );

            assert!(result.is_err());

            // 初始化被拒绝后，原链标识必须保持不变。
            assert_eq!(
                store.stored_chain_id().unwrap(),
                Some("test-chain".to_owned())
            );

            // 原有状态仍然可以读取。
    

            store.validator_set_state().unwrap();
            store.locked_pc().unwrap();
            store.highest_view_entered().unwrap();
            store.highest_pc().unwrap();
        }
    }


    #[test]
    fn clear_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();

        {
            let mut store = RocksStore::open(dir.path()).unwrap();

            let mut batch = RocksWriteBatch::new();
            batch.set(b"a", b"one");
            batch.set(b"b", b"two");
            store.write(batch);

            assert!(!store.is_empty().unwrap());

            store.clear();

            assert!(store.is_empty().unwrap());
            assert_eq!(store.get(b"a"), None);
            assert_eq!(store.get(b"b"), None);
        }

        // 确认删除操作也已经持久保存。
        {
            let store = RocksStore::open(dir.path()).unwrap();

            assert!(store.is_empty().unwrap());
            assert_eq!(store.get(b"a"), None);
            assert_eq!(store.get(b"b"), None);
        }
    }


    #[test]
    fn batch_overwrites_existing_value() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = RocksStore::open(dir.path()).unwrap();

        // 先保存旧值。
        let mut batch = RocksWriteBatch::new();
        batch.set(b"height", b"100");
        store.write(batch);

        // 同一批次连续更新，最后一次写入应生效。
        let mut batch = RocksWriteBatch::new();
        batch.set(b"height", b"101");
        batch.set(b"height", b"102");

        // 批次尚未提交，数据库仍然是旧值。
        assert_eq!(store.get(b"height"), Some(b"100".to_vec()));

        store.write(batch);

        assert_eq!(store.get(b"height"), Some(b"102".to_vec()));
    }
}


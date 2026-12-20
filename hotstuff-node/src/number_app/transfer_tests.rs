use super::*;
use ed25519_dalek::SigningKey;

fn initial_transfer_state(alice: &AccountId, bob: &AccountId) -> AppStateUpdates {
    let mut updates = AppStateUpdates::new();
    updates.insert(balance_key(alice), 100u64.to_le_bytes().to_vec());
    updates.insert(balance_key(bob), 20u64.to_le_bytes().to_vec());
    updates
}

#[test]
fn signed_transfer_updates_both_balances() {
    // 固定私钥只用于测试。
    let alice_key = SigningKey::from_bytes(&[1u8; 32]);
    let bob_key = SigningKey::from_bytes(&[2u8; 32]);

    let from = alice_key.verifying_key().to_bytes();
    let to = bob_key.verifying_key().to_bytes();
    let parent_state = initial_transfer_state(&from, &to);

    let tx = Tx::new_transfer(&alice_key, to, 7).expect("创建签名交易");

    let (_, updates) = execute_transactions(
        0,
        vec![tx],
        |key| parent_state.get_insert(&key.to_vec()).cloned(),
        InvalidTransactionPolicy::Reject,
    )
    .expect("转账应该通过验证");
    let updates = updates.expect("转账应该产生状态更新");

    assert_eq!(
        updates.get_insert(&balance_key(&from)).cloned(),
        Some(93u64.to_le_bytes().to_vec()),
    );
    assert_eq!(
        updates.get_insert(&balance_key(&to)).cloned(),
        Some(27u64.to_le_bytes().to_vec()),
    );
}

#[test]
fn proposal_hashes_only_successful_transactions() {
    let alice = SigningKey::from_bytes(&[1; 32]);
    let bob = SigningKey::from_bytes(&[2; 32]);
    let from = alice.verifying_key().to_bytes();
    let to = bob.verifying_key().to_bytes();
    let mut parent_state = initial_transfer_state(&from, &to);
    let executed = Tx::new_transfer(&alice, to, 1).unwrap();
    parent_state.insert(executed.execution_key(), vec![1]);

    let first = Tx::new_transfer(&alice, to, 70).unwrap();
    let insufficient = Tx::new_transfer(&alice, to, 50).unwrap();
    let mut invalid_signature = Tx::new_transfer(&alice, to, 1).unwrap();
    if let Tx::Transfer { signature, .. } = &mut invalid_signature {
        signature[0] ^= 1;
    }
    let last = Tx::new_transfer(&alice, to, 10).unwrap();

    let mut candidates = vec![executed.clone(); MAX_TXS_PER_BLOCK];
    candidates.extend([
        first.clone(),
        insufficient.clone(),
        first.clone(),
        invalid_signature.clone(),
        last.clone(),
    ]);
    let app = NumberApp::new(Arc::new(Mutex::new(candidates)));
    let read_parent_state = |key: &[u8]| parent_state.get_insert(&key.to_vec()).cloned();
    let proposal = app.build_proposal_from_state(0, read_parent_state).unwrap();

    let expected_payload = encode_transactions(&[first.clone(), last]).unwrap();
    let payload = proposal.data.vec()[0].bytes();
    assert_eq!(payload, expected_payload.as_slice());
    let mut hasher = CryptoHasher::new();
    hasher.update(&expected_payload);
    assert_eq!(
        proposal.data_hash,
        CryptoHash::new(hasher.finalize().into())
    );

    let (_, validated_updates) = execute_transactions(
        0,
        decode_transactions(payload).unwrap(),
        read_parent_state,
        InvalidTransactionPolicy::Reject,
    )
    .unwrap();
    let proposed_updates = proposal.app_state_updates.unwrap();
    let validated_updates = validated_updates.unwrap();
    for updates in [&proposed_updates, &validated_updates] {
        assert_eq!(
            updates.get_insert(&balance_key(&from)),
            Some(&20u64.to_le_bytes().to_vec())
        );
        assert_eq!(
            updates.get_insert(&balance_key(&to)),
            Some(&100u64.to_le_bytes().to_vec())
        );
        assert!(updates.get_insert(&insufficient.execution_key()).is_none());
    }

    for invalid in [executed, insufficient, first.clone(), invalid_signature] {
        assert!(execute_transactions(
            0,
            vec![first.clone(), invalid],
            read_parent_state,
            InvalidTransactionPolicy::Reject,
        )
        .is_err());
    }
}

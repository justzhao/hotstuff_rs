use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use hotstuff_block_rs::{
    block_tree::pluggables::KVGet,
    types::data_types::CryptoHash,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};

use crate::{
    number_app::{NumberApp, Tx},
    status_http::StatusState,
};

pub(crate) fn routes() -> Router<StatusState> {
    Router::new()
        .route("/blocks/{height}", get(get_block))
        .route("/blocks/by-hash", get(get_block_by_hash))
}
#[derive(Serialize)]
struct BlockResponse {
    height: u64,
    hash: String,
    transactions: Vec<TransactionResponse>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TransactionResponse {
    Increment {
        id: String,
    },
    Transfer {
        id: String,
        from: String,
        to: String,
        amount: String,
    },
}

async fn get_block(
    State(state): State<StatusState>,
    Path(height): Path<u64>,
) -> Result<Json<BlockResponse>, StatusCode> {
    let block = tokio::task::spawn_blocking(move || {
        NumberApp::committed_block_transactions(&state.store, height)
    })
    .await
    .map_err(|error| {
        log::error!("区块查询任务失败：{error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?
    .map_err(|error| {
        log::error!("读取区块 {height} 失败：{error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let (hash, transactions) = block.ok_or(StatusCode::NOT_FOUND)?;


    Ok(block_json(height,hash,transactions))
    
}


#[derive(Deserialize)]
struct BlockHashQuery {
    hash: String,
}

async fn get_block_by_hash(
    State(state): State<StatusState>,
    Query(query): Query<BlockHashQuery>,
) -> Result<Json<BlockResponse>, StatusCode> {
    let bytes = STANDARD.decode(&query.hash)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let bytes: [u8; 32] = bytes.try_into()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let hash = CryptoHash::new(bytes);

    let block = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        let Some(height) = state.store.block_height(&hash)
            .map_err(|error| std::io::Error::other(format!("{error:?}")))?
        else {
            return Ok(None);
        };

        let height = height.int();
        let committed = NumberApp::committed_block_transactions(&state.store, height)?;
        Ok(committed.and_then(|(committed_hash, transactions)| {
            (committed_hash == hash).then_some((height, transactions))
        }))
    })
    .await
    .map_err(|error| {
        log::error!("区块查询任务失败：{error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?
    .map_err(|error| {
        log::error!("按哈希读取区块失败：{error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let (height, transactions) = block.ok_or(StatusCode::NOT_FOUND)?;
    Ok(block_json(height, hash, transactions))
}


fn block_json(height: u64, hash: CryptoHash, transactions: Vec<Tx>) -> Json<BlockResponse> {
    let transactions = transactions
        .into_iter()
        .map(|tx| match tx {
            Tx::Increment { id } => TransactionResponse::Increment {
                id: STANDARD.encode(id),
            },
            Tx::Transfer { id, from, to, amount, .. } => TransactionResponse::Transfer {
                id: STANDARD.encode(id),
                from: STANDARD.encode(from),
                to: STANDARD.encode(to),
                amount: amount.to_string(),
            },
        })
        .collect();

    Json(BlockResponse {
        height,
        hash: STANDARD.encode(hash.bytes()),
        transactions,
    })

}

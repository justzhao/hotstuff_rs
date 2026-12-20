use std::io;

use axum::{extract::State, http::StatusCode, response::Html, routing::get, Json, Router};
use ed25519_dalek::VerifyingKey;
use serde::Serialize;
use tokio::{net::TcpListener, sync::watch};

use crate::{
    node_status::{read_chain_status, ChainStatus},
    storage::RocksStore,
};

#[derive(Clone)]
pub(crate) struct StatusState {
    pub(crate) store: RocksStore,
    pub(crate) local_public_key: VerifyingKey,
    pub(crate) peer_id: String,
    pub(crate) peer_count_rx: watch::Receiver<usize>,
}

#[derive(Serialize)]
struct StatusResponse {
    peer_id: String,
    connected_peers: usize,
    #[serde(flatten)]
    chain: ChainStatus,
}

async fn get_status(
    State(state): State<StatusState>,
) -> Result<Json<StatusResponse>, StatusCode> {
    let StatusState {
        store,
        local_public_key,
        peer_id,
        peer_count_rx,
    } = state;

    let chain = tokio::task::spawn_blocking(move || {
        read_chain_status(&store, &local_public_key)
    })
    .await
    .map_err(|error| {
        log::error!("状态查询任务失败：{error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?
    .map_err(|error| {
        log::error!("读取链状态失败：{error:?}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let connected_peers = *peer_count_rx.borrow();

    Ok(Json(StatusResponse {
        peer_id,
        connected_peers,
        chain,
    }))
}

pub(crate) async fn serve(address: &str, state: StatusState) -> io::Result<()> {
    let app = Router::new()
        .route("/status", get(get_status))
        .route("/admin", get(|| async { Html(include_str!("admin.html")) }))
        .merge(crate::block_http::routes())
        .with_state(state);

    let listener = TcpListener::bind(address).await?;
    log::info!("HTTP 正在监听：http://{}", listener.local_addr()?);

    axum::serve(listener, app).await
}

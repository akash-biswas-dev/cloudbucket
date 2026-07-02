use std::sync::Arc;

use axum::{
    extract::{Path, Request, State},
    http::StatusCode,
};

use crate::local_storage::LocalStorage;

#[derive(Clone)]
pub struct HttpState {
    pub sn: Arc<LocalStorage>,
}

pub async fn handle_updaload(
    State(_state): State<HttpState>,
    Path(file_id): Path<String>,
    _req: Request,
) -> StatusCode {
    println!("The file id {}", file_id);
    StatusCode::CREATED
}

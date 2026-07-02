pub mod cluster_lb;
pub mod local_storage;
pub mod nimbus_public_grpc_handler;
pub mod nimbus_public_http_handler;
pub mod proto_gen;
pub mod storage;

use std::sync::Arc;

use proto_gen::{
    nimbus_cluster_lb::v1::url_generator_service_server::UrlGeneratorServiceServer,
    nimbus_public::v1::nimbus_public_service_server::NimbusPublicServiceServer,
};

use nimbus_public_grpc_handler::NimbusCoreService;

use serde_json::json;
use tonic::transport::Server;

use crate::local_storage::LocalStorage;

use nimbus_public_http_handler::HttpState;

use axum::{
    Json, Router,
    http::StatusCode,
    routing::{get, post},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let grpc_address = "127.0.0.1:50051";
    let http_address = "0.0.0.0:8080";

    let local_storage_ref = Arc::new(LocalStorage::new());

    let storage_service = NimbusCoreService::new(local_storage_ref.clone());

    // build our application with a single route
    let app = Router::new()
        .route(
            "/api/v1/objects/{file_id}",
            post(nimbus_public_http_handler::handle_updaload),
        )
        .route(
            "/healthz",
            get(|| async {
                let body = json!({
                    "status":"ok"
                });

                (StatusCode::OK, Json(body))
            }),
        )
        .with_state(HttpState {
            sn: local_storage_ref.clone(),
        });

    // Start axum server.

    let http_listener = tokio::net::TcpListener::bind(http_address).await.unwrap();
    let http_server = axum::serve(http_listener, app);

    // Configure the gRPC server.

    let sock_addr = grpc_address.parse()?;
    let lb_service = cluster_lb::ClusterLB::new(&grpc_address);
    let grpc_server = Server::builder()
        .add_service(NimbusPublicServiceServer::new(storage_service))
        .add_service(UrlGeneratorServiceServer::new(lb_service))
        .serve(sock_addr);

    println!(" -> Axum HTTP server running on port 8080");
    println!(" -> Tonic gRPC server running on port 50051");

    // 3. Run them concurrently on the same Tokio runtime
    // tokio::join! takes both futures and polls them simultaneously.
    let (axum_result, grpc_result) = tokio::join!(http_server, grpc_server);

    // Handle results if either server shuts down
    if let Err(e) = axum_result {
        eprintln!("Axum server error: {}", e);
    }
    if let Err(e) = grpc_result {
        eprintln!("gRPC server error: {}", e);
    }

    Ok(())
}

use axum::{Json, Router, routing::get};
use serde::Serialize;

pub const SERVICE_NAME: &str = env!("CARGO_PKG_NAME");
pub const SERVICE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Serialize)]
pub struct ServiceInfo {
    pub name: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct Health {
    pub status: &'static str,
}

pub fn app() -> Router {
    Router::new()
        .route("/", get(service_info))
        .route("/health", get(health))
}

async fn service_info() -> Json<ServiceInfo> {
    Json(ServiceInfo {
        name: SERVICE_NAME,
        version: SERVICE_VERSION,
    })
}

async fn health() -> Json<Health> {
    Json(Health { status: "ok" })
}

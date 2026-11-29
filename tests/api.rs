use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

async fn get_json(path: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .uri(path)
        .body(Body::empty())
        .expect("request should build");
    let response = fleet_rust::app()
        .oneshot(request)
        .await
        .expect("app should answer");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body should collect")
        .to_bytes();
    let json = serde_json::from_slice(&bytes).expect("body should be json");
    (status, json)
}

#[tokio::test]
async fn health_reports_ok() {
    let (status, body) = get_json("/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
}

#[tokio::test]
async fn root_reports_service_identity() {
    let (status, body) = get_json("/").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], fleet_rust::SERVICE_NAME);
    assert_eq!(body["version"], fleet_rust::SERVICE_VERSION);
}

#[tokio::test]
async fn unknown_path_is_not_found() {
    let request = Request::builder()
        .uri("/nope")
        .body(Body::empty())
        .expect("request should build");
    let response = fleet_rust::app()
        .oneshot(request)
        .await
        .expect("app should answer");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use fleet_core::CoreError;
use fleet_proto::ProtoError;
use serde::Serialize;
use tracing::warn;

#[derive(Debug, Serialize)]
struct ErrorBody {
    code: &'static str,
    error: String,
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    www_authenticate: bool,
}

impl ApiError {
    #[must_use]
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "bad_request",
            message: message.into(),
            www_authenticate: false,
        }
    }

    #[must_use]
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthorized",
            message: message.into(),
            www_authenticate: true,
        }
    }

    #[must_use]
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "forbidden",
            message: message.into(),
            www_authenticate: false,
        }
    }

    #[must_use]
    pub fn payload_too_large(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: "payload_too_large",
            message: message.into(),
            www_authenticate: false,
        }
    }
}

impl From<ProtoError> for ApiError {
    fn from(err: ProtoError) -> Self {
        Self::bad_request(err.to_string())
    }
}

impl From<CoreError> for ApiError {
    fn from(err: CoreError) -> Self {
        let (status, code, message) = match &err {
            CoreError::InvalidConfig(_) | CoreError::Protocol(_) => {
                (StatusCode::BAD_REQUEST, "invalid_config", err.to_string())
            }
            CoreError::OwnerMismatch { .. } | CoreError::SnapshotOwnerMismatch { .. } => (
                StatusCode::FORBIDDEN,
                "owner_mismatch",
                "access denied: resource is owned by another user".to_string(),
            ),
            CoreError::SandboxNotFound(_) => (
                StatusCode::NOT_FOUND,
                "sandbox_not_found",
                "sandbox not found".to_string(),
            ),
            CoreError::SnapshotNotFound(_) => (
                StatusCode::NOT_FOUND,
                "snapshot_not_found",
                "snapshot not found".to_string(),
            ),
            CoreError::SandboxAlreadyExists(_) => (
                StatusCode::CONFLICT,
                "sandbox_already_exists",
                "sandbox already exists".to_string(),
            ),
            CoreError::SnapshotAlreadyExists(_) => (
                StatusCode::CONFLICT,
                "snapshot_already_exists",
                "snapshot already exists".to_string(),
            ),
            CoreError::InvalidTransition { .. } | CoreError::UnexpectedState { .. } => {
                (StatusCode::CONFLICT, "invalid_state", err.to_string())
            }
            CoreError::ConcurrentModification { .. } => (
                StatusCode::CONFLICT,
                "concurrent_modification",
                err.to_string(),
            ),
            CoreError::ImageNotFound(reference) => (
                StatusCode::NOT_FOUND,
                "image_not_found",
                format!(
                    "image '{reference}' has not been pulled; POST /v1/images/pull first or start the server with --auto-pull"
                ),
            ),
            CoreError::SnapshotHasChildren(_) => (
                StatusCode::CONFLICT,
                "snapshot_has_children",
                "snapshot has dependent child snapshots".to_string(),
            ),
            CoreError::SnapshotInUse(_) => (
                StatusCode::CONFLICT,
                "snapshot_in_use",
                "snapshot is referenced by active sandboxes".to_string(),
            ),
            CoreError::Network(_) => {
                warn!(error = %err, "network error handling HTTP request");
                (
                    StatusCode::BAD_GATEWAY,
                    "network_error",
                    "network subsystem error".to_string(),
                )
            }
            CoreError::Storage(_) => {
                warn!(error = %err, "storage error handling HTTP request");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "storage_error",
                    "storage subsystem error".to_string(),
                )
            }
            CoreError::Driver(_) => {
                warn!(error = %err, "driver error handling HTTP request");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "driver_error",
                    "runtime driver error".to_string(),
                )
            }
            CoreError::UnsupportedCapability(_) => (
                StatusCode::NOT_IMPLEMENTED,
                "unsupported_capability",
                err.to_string(),
            ),
        };

        Self {
            status,
            code,
            message,
            www_authenticate: false,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(ErrorBody {
            code: self.code,
            error: self.message,
        });
        let mut resp = (self.status, body).into_response();
        if self.www_authenticate {
            resp.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        resp
    }
}

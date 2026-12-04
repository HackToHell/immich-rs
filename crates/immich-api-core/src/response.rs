use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use immich_core::{ApiError, ErrorBody};

/// Wrapper around `immich_core::ApiError` implementing Axum `IntoResponse`
/// with upstream Immich's exact `{ message, error, statusCode, correlationId }` wire format.
#[derive(Debug)]
pub struct HttpError {
    pub inner: ApiError,
    pub correlation_id: Option<String>,
}

impl HttpError {
    pub fn with_correlation_id(mut self, cid: impl Into<String>) -> Self {
        self.correlation_id = Some(cid.into());
        self
    }
}

impl From<ApiError> for HttpError {
    fn from(inner: ApiError) -> Self {
        Self {
            inner,
            correlation_id: None,
        }
    }
}

impl From<sqlx::Error> for HttpError {
    fn from(err: sqlx::Error) -> Self {
        Self::from(ApiError::Database(err))
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.inner.status_code())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body: ErrorBody = self.inner.to_body(self.correlation_id);
        (status, Json(body)).into_response()
    }
}

pub type HttpResult<T> = Result<T, HttpError>;

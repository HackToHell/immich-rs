use immich_core::ApiError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GeoError {
    #[error("invalid coordinates: lat={lat}, lon={lon}")]
    InvalidCoordinates { lat: f64, lon: f64 },

    #[error("invalid bounding box: {0}")]
    InvalidBoundingBox(String),

    #[error("invalid dataset record at line {line}: {message}")]
    InvalidRecord { line: usize, message: String },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON parse error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

impl From<GeoError> for ApiError {
    fn from(err: GeoError) -> Self {
        match err {
            GeoError::InvalidCoordinates { .. }
            | GeoError::InvalidBoundingBox(_)
            | GeoError::InvalidRecord { .. }
            | GeoError::Json(_) => ApiError::BadRequest(err.to_string()),
            GeoError::Io(e) => ApiError::Internal(format!("geo I/O error: {e}")),
            GeoError::Database(e) => ApiError::Database(e),
        }
    }
}

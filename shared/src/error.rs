use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum AppError {
    #[error("{0}")]
    Unexpected(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        use AppError::*;
        let status_code = match self {
            e @ Unexpected(_) => {
                tracing::error!(error.cause_chain = ?e, error.message = %e, "Unexpected error happened");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        status_code.into_response()
    }
}

pub type AppResult<T> = std::result::Result<T, AppError>;

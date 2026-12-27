use axum::{
    extract::rejection::{JsonRejection, PathRejection, QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub details: Value,
    pub request_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("{message}")]
    Api {
        status: StatusCode,
        code: &'static str,
        message: String,
        details: Value,
    },
    #[error("Rate limit exceeded")]
    RateLimited {
        limit: u64,
        remaining: u64,
        reset_epoch_secs: u64,
        retry_after_secs: u64,
        policy: String,
    },
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),
}

impl AppError {
    pub fn bad_request(code: &'static str, message: impl Into<String>) -> Self {
        Self::Api {
            status: StatusCode::BAD_REQUEST,
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    pub fn validation(message: impl Into<String>, details: Value) -> Self {
        Self::Api {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "VALIDATION_ERROR",
            message: message.into(),
            details,
        }
    }

    pub fn unauthorized(code: &'static str, message: impl Into<String>) -> Self {
        Self::Api {
            status: StatusCode::UNAUTHORIZED,
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    pub fn forbidden(code: &'static str, message: impl Into<String>) -> Self {
        Self::Api {
            status: StatusCode::FORBIDDEN,
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    pub fn not_found(code: &'static str, message: impl Into<String>) -> Self {
        Self::Api {
            status: StatusCode::NOT_FOUND,
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    pub fn conflict(code: &'static str, message: impl Into<String>, details: Value) -> Self {
        Self::Api {
            status: StatusCode::CONFLICT,
            code,
            message: message.into(),
            details,
        }
    }

    pub fn internal_msg(message: impl Into<String>) -> Self {
        Self::Api {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "INTERNAL_ERROR",
            message: message.into(),
            details: json!({}),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let request_id = Uuid::now_v7().to_string();
        match self {
            AppError::Api {
                status,
                code,
                message,
                details,
            } => (
                status,
                Json(ErrorEnvelope {
                    error: ErrorBody {
                        code: code.to_string(),
                        message,
                        details,
                        request_id,
                    },
                }),
            )
                .into_response(),
            AppError::RateLimited {
                limit,
                remaining,
                reset_epoch_secs,
                retry_after_secs,
                policy,
            } => {
                let mut res = (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(ErrorEnvelope {
                        error: ErrorBody {
                            code: "RATE_LIMIT_EXCEEDED".to_string(),
                            message: format!(
                                "Rate limit exceeded. Retry after {retry_after_secs}s."
                            ),
                            details: json!({
                                "retry_after_seconds": retry_after_secs,
                                "policy": policy,
                            }),
                            request_id,
                        },
                    }),
                )
                    .into_response();
                let headers = res.headers_mut();
                if let Ok(v) = limit.to_string().parse() {
                    headers.insert("x-ratelimit-limit", v);
                }
                if let Ok(v) = remaining.to_string().parse() {
                    headers.insert("x-ratelimit-remaining", v);
                }
                if let Ok(v) = reset_epoch_secs.to_string().parse() {
                    headers.insert("x-ratelimit-reset", v);
                }
                if let Ok(v) = retry_after_secs.to_string().parse() {
                    headers.insert("retry-after", v);
                }
                if let Ok(v) = policy.parse() {
                    headers.insert("x-ratelimit-policy", v);
                }
                res
            }
            AppError::Database(err) => {
                tracing::error!(error = %err, "Database error");
                if let sqlx::Error::Database(db_err) = &err {
                    let code = db_err.code().unwrap_or_default();
                    if code == "23505" {
                        return AppError::conflict(
                            "UNIQUE_CONSTRAINT_VIOLATION",
                            "A conflicting record already exists",
                            json!({ "constraint": db_err.constraint() }),
                        )
                        .into_response();
                    }
                    if code == "23514" {
                        return AppError::conflict(
                            "CONSTRAINT_VIOLATION",
                            "Operation violates a domain invariant",
                            json!({ "constraint": db_err.constraint() }),
                        )
                        .into_response();
                    }
                    if code == "23503" {
                        return AppError::not_found(
                            "REFERENCE_NOT_FOUND",
                            "Referenced resource does not exist",
                        )
                        .into_response();
                    }
                }
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorEnvelope {
                        error: ErrorBody {
                            code: "DATABASE_ERROR".to_string(),
                            message: "Database operation failed".to_string(),
                            details: json!({}),
                            request_id,
                        },
                    }),
                )
                    .into_response()
            }
            AppError::Redis(err) => {
                tracing::error!(error = %err, "Redis error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorEnvelope {
                        error: ErrorBody {
                            code: "CACHE_ERROR".to_string(),
                            message: "Realtime store operation failed".to_string(),
                            details: json!({}),
                            request_id,
                        },
                    }),
                )
                    .into_response()
            }
            AppError::Internal(err) => {
                tracing::error!(error = %err, "Internal error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorEnvelope {
                        error: ErrorBody {
                            code: "INTERNAL_ERROR".to_string(),
                            message: "Internal server error".to_string(),
                            details: json!({}),
                            request_id,
                        },
                    }),
                )
                    .into_response()
            }
        }
    }
}

pub fn json_rejection_error(err: JsonRejection) -> AppError {
    AppError::bad_request("INVALID_JSON", err.body_text())
}

pub fn path_rejection_error(err: PathRejection) -> AppError {
    AppError::bad_request("INVALID_PATH_PARAM", err.body_text())
}

pub fn query_rejection_error(err: QueryRejection) -> AppError {
    AppError::bad_request("INVALID_QUERY_PARAM", err.body_text())
}

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::Row;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    domain::webhook_crypto::{verify_webhook_signature, SignatureError},
    error::AppError,
    state::AppState,
};

#[derive(Debug, Deserialize, ToSchema)]
pub struct PaymentWebhookData {
    pub order_id: Uuid,
    pub amount: f64,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct PaymentWebhookPayload {
    pub id: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub data: PaymentWebhookData,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PaymentWebhookAck {
    pub received: bool,
    pub duplicate: bool,
    pub event_id: String,
    pub order_status: Option<String>,
}

/// Exact Test Hook #3: POST /api/payments/webhook
/// Reads raw bytes BEFORE JSON parsing, verifies HMAC-SHA256 in constant time, enforces ±300s replay window,
/// deduplicates by event.id inside the same ACID transaction that marks payment SUCCEEDED and moves PLACED -> ACCEPTED.
#[utoipa::path(
    post,
    path = "/api/payments/webhook",
    tag = "Payments",
    request_body = PaymentWebhookPayload,
    responses(
        (status = 200, description = "Webhook processed or duplicate acknowledged", body = PaymentWebhookAck),
        (status = 401, description = "Invalid, forged, or expired signature", body = crate::error::ErrorEnvelope),
        (status = 400, description = "Invalid payload or amount mismatch", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn payment_webhook(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let sig_header = headers
        .get("x-signature")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            state
                .metrics
                .webhook_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            AppError::unauthorized("MISSING_SIGNATURE", "Missing X-Signature header")
        })?;

    let now_secs = Utc::now().timestamp();
    verify_webhook_signature(
        sig_header,
        &state.config.payment_webhook_secret,
        &raw_body,
        now_secs,
        state.config.webhook_tolerance_seconds,
    )
    .map_err(|err| {
        state
            .metrics
            .webhook_rejected
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match err {
            SignatureError::MissingOrMalformed => {
                AppError::unauthorized("MALFORMED_SIGNATURE", "Malformed X-Signature header")
            }
            SignatureError::TimestampExpired => {
                AppError::unauthorized("SIGNATURE_EXPIRED", "Webhook timestamp outside replay window")
            }
            SignatureError::InvalidSignature => {
                AppError::unauthorized("INVALID_SIGNATURE", "Webhook HMAC signature verification failed")
            }
        }
    })?;

    let payload: PaymentWebhookPayload = serde_json::from_slice(&raw_body)
        .map_err(|e| AppError::bad_request("INVALID_JSON", format!("Invalid webhook JSON: {e}")))?;

    if payload.id.trim().is_empty() {
        return Err(AppError::validation(
            "Webhook event id is required",
            json!({ "field": "id" }),
        ));
    }

    let mut tx = state.db.begin().await?;

    // Check order existence first (canonical lock: orders -> webhook_events)
    let order_row = sqlx::query("SELECT id, status, total, payment_status FROM orders WHERE id = $1 FOR UPDATE")
        .bind(payload.data.order_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::not_found("ORDER_NOT_FOUND", "Order referenced by webhook not found"))?;

    let current_status: String = order_row.get("status");
    let order_total: f64 = order_row.get("total");

    // Transactional idempotent event ledger
    let inserted = sqlx::query(
        r#"
        INSERT INTO webhook_events (event_id, order_id, event_type, amount)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (event_id) DO NOTHING
        "#,
    )
    .bind(payload.id.trim())
    .bind(payload.data.order_id)
    .bind(&payload.event_type)
    .bind(payload.data.amount)
    .execute(&mut *tx)
    .await?;

    if inserted.rows_affected() == 0 {
        tx.commit().await?;
        state
            .metrics
            .webhook_duplicates
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok((
            StatusCode::OK,
            Json(PaymentWebhookAck {
                received: true,
                duplicate: true,
                event_id: payload.id,
                order_status: Some(current_status),
            }),
        ));
    }

    let mut resulting_status = current_status.clone();
    match payload.event_type.as_str() {
        "payment.succeeded" => {
            if !payload.data.amount.is_finite()
                || payload.data.amount <= 0.0
                || (payload.data.amount - order_total).abs() > 0.01
            {
                tx.rollback().await?;
                return Err(AppError::bad_request(
                    "AMOUNT_MISMATCH",
                    format!(
                        "Webhook amount ({}) does not match order total ({})",
                        payload.data.amount, order_total
                    ),
                ));
            }
            // Dual-compatible Pattern A/B:
            // Moves PLACED -> ACCEPTED while leaving restaurant_accepted_at = NULL so a subsequent
            // restaurant POST /status {"status":"ACCEPTED"} also returns 200 OK idempotently.
            let updated = sqlx::query(
                r#"
                UPDATE orders
                SET payment_status = 'SUCCEEDED',
                    paid_at = COALESCE(paid_at, now()),
                    status = CASE WHEN status = 'PLACED' THEN 'ACCEPTED' ELSE status END,
                    accepted_at = CASE WHEN status = 'PLACED' THEN now() ELSE accepted_at END,
                    updated_at = now()
                WHERE id = $1
                RETURNING status
                "#,
            )
            .bind(payload.data.order_id)
            .fetch_one(&mut *tx)
            .await?;
            resulting_status = updated.get("status");

            sqlx::query(
                "INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, 'PAYMENT_SUCCEEDED', $2)",
            )
            .bind(payload.data.order_id)
            .bind(json!({ "event_id": payload.id, "amount": payload.data.amount, "new_status": resulting_status }))
            .execute(&mut *tx)
            .await?;
        }
        "payment.failed" => {
            sqlx::query(
                r#"UPDATE orders SET payment_status = 'FAILED', updated_at = now() WHERE id = $1"#,
            )
            .bind(payload.data.order_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, 'PAYMENT_FAILED', $2)",
            )
            .bind(payload.data.order_id)
            .bind(json!({ "event_id": payload.id }))
            .execute(&mut *tx)
            .await?;
        }
        _ => {}
    }

    tx.commit().await?;
    state
        .metrics
        .webhook_processed
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    if resulting_status != current_status {
        state
            .events
            .publish_order_event(
                payload.data.order_id,
                &json!({
                    "type": "status_update",
                    "order_id": payload.data.order_id,
                    "status": resulting_status,
                    "payment_status": "SUCCEEDED",
                    "timestamp": Utc::now().to_rfc3339(),
                }),
            )
            .await;
    }

    Ok((
        StatusCode::OK,
        Json(PaymentWebhookAck {
            received: true,
            duplicate: false,
            event_id: payload.id,
            order_status: Some(resulting_status),
        }),
    ))
}

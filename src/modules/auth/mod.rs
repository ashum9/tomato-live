use std::sync::Arc;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sqlx::Row;
use subtle::ConstantTimeEq;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    domain::{geo_eta::validate_lat_lng, order_fsm::Role},
    error::AppError,
    middleware::{
        auth::mint_jwt,
        rate_limit::{check_gcra, client_ip_from_headers, key_ip, LIMIT_AUTH_IP},
    },
    state::AppState,
};

type HmacSha256 = Hmac<Sha256>;

fn hash_password(password: &str) -> String {
    let salt: [u8; 16] = rand::random();
    let salt_hex = hex::encode(salt);
    let dk = derive_password_key(&salt, password.as_bytes(), 10_000);
    format!("pbkdf2-sha256$10000${salt_hex}${}", hex::encode(dk))
}

fn verify_password(stored: &str, password: &str) -> bool {
    let parts: Vec<&str> = stored.split('$').collect();
    if parts.len() != 4 || parts[0] != "pbkdf2-sha256" {
        return false;
    }
    let Ok(iters) = parts[1].parse::<u32>() else {
        return false;
    };
    let (Ok(salt), Ok(expected)) = (hex::decode(parts[2]), hex::decode(parts[3])) else {
        return false;
    };
    let actual = derive_password_key(&salt, password.as_bytes(), iters);
    actual.len() == expected.len() && actual.as_slice().ct_eq(expected.as_slice()).into()
}

fn derive_password_key(salt: &[u8], password: &[u8], rounds: u32) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(password).expect("HMAC key");
    mac.update(salt);
    let mut block: [u8; 32] = mac.finalize().into_bytes().into();
    let mut out = block;
    for _ in 1..rounds {
        let mut mac = HmacSha256::new_from_slice(password).expect("HMAC key");
        mac.update(&block);
        block = mac.finalize().into_bytes().into();
        for (o, b) in out.iter_mut().zip(block.iter()) {
            *o ^= *b;
        }
    }
    out
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct RegisterRequest {
    pub email: String,
    pub password: String,
    pub role: Role,
    pub name: Option<String>,
    pub capacity: Option<i32>,
    pub lat: Option<f64>,
    pub lng: Option<f64>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct LoginRequest {
    pub email: String,
    pub password: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AuthResponse {
    pub id: Uuid,
    pub role: Role,
    pub name: String,
    pub token: String,
}

#[utoipa::path(
    post,
    path = "/api/auth/register",
    tag = "Auth",
    request_body = RegisterRequest,
    responses(
        (status = 201, description = "Actor registered", body = AuthResponse),
        (status = 409, description = "Email already exists", body = crate::error::ErrorEnvelope),
        (status = 429, description = "Rate limit exceeded", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn register(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<RegisterRequest>,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip_from_headers(&headers);
    let rl = check_gcra(&state, key_ip("auth", &ip), LIMIT_AUTH_IP, None).await?;

    let email = req.email.trim().to_ascii_lowercase();
    if !email.contains('@') || email.len() < 5 {
        return Err(AppError::validation(
            "Valid email address is required",
            serde_json::json!({ "field": "email" }),
        ));
    }
    if req.password.len() < 6 {
        return Err(AppError::validation(
            "Password must be at least 6 characters",
            serde_json::json!({ "field": "password" }),
        ));
    }
    let lat = req.lat.unwrap_or(state.config.default_city_lat);
    let lng = req.lng.unwrap_or(state.config.default_city_lng);
    if !validate_lat_lng(lat, lng) {
        return Err(AppError::validation(
            "Invalid latitude or longitude",
            serde_json::json!({ "lat": lat, "lng": lng }),
        ));
    }

    let id = Uuid::now_v7();
    let name = req
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{}-{}", req.role.as_str(), &id.to_string()[..8]));
    let pw_hash = hash_password(&req.password);

    let mut tx = state.db.begin().await?;
    sqlx::query(
        r#"
        INSERT INTO actors (id, role, name, email, password_hash, default_lat, default_lng)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        "#,
    )
    .bind(id)
    .bind(req.role.as_str())
    .bind(&name)
    .bind(&email)
    .bind(&pw_hash)
    .bind(lat)
    .bind(lng)
    .execute(&mut *tx)
    .await?;

    if req.role == Role::Rider {
        let cap = req.capacity.unwrap_or(2).max(1);
        sqlx::query(
            r#"
            INSERT INTO riders (id, name, capacity, active_order_count, pending_offer_count, is_online, last_lat, last_lng)
            VALUES ($1, $2, $3, 0, 0, false, $4, $5)
            "#,
        )
        .bind(id)
        .bind(&name)
        .bind(cap)
        .bind(lat)
        .bind(lng)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;

    let token = mint_jwt(
        &state.config.jwt_secret,
        id,
        req.role,
        state.config.jwt_ttl_seconds,
    )?;

    let mut resp = (
        StatusCode::CREATED,
        Json(AuthResponse {
            id,
            role: req.role,
            name,
            token,
        }),
    )
        .into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}

#[utoipa::path(
    post,
    path = "/api/auth/login",
    tag = "Auth",
    request_body = LoginRequest,
    responses(
        (status = 200, description = "Authenticated", body = AuthResponse),
        (status = 401, description = "Invalid credentials", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<LoginRequest>,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip_from_headers(&headers);
    let rl = check_gcra(&state, key_ip("auth", &ip), LIMIT_AUTH_IP, None).await?;

    let email = req.email.trim().to_ascii_lowercase();
    let row = sqlx::query(
        "SELECT id, role, name, password_hash FROM actors WHERE email = $1",
    )
    .bind(&email)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::unauthorized("INVALID_CREDENTIALS", "Invalid email or password"))?;

    let stored_hash: Option<String> = row.get("password_hash");
    let valid = stored_hash
        .as_deref()
        .map(|h| verify_password(h, &req.password))
        .unwrap_or(false);
    if !valid {
        return Err(AppError::unauthorized(
            "INVALID_CREDENTIALS",
            "Invalid email or password",
        ));
    }

    let id: Uuid = row.get("id");
    let role_str: String = row.get("role");
    let role = Role::parse(&role_str).unwrap_or(Role::Customer);
    let name: String = row.get("name");
    let token = mint_jwt(
        &state.config.jwt_secret,
        id,
        role,
        state.config.jwt_ttl_seconds,
    )?;

    let mut resp = (
        StatusCode::OK,
        Json(AuthResponse {
            id,
            role,
            name,
            token,
        }),
    )
        .into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}

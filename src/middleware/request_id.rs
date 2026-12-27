use axum::{
    extract::Request,
    http::{HeaderName, HeaderValue},
    middleware::Next,
    response::Response,
};
use uuid::Uuid;

pub static X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

pub async fn request_id_middleware(mut req: Request, next: Next) -> Response {
    let req_id = req
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| Uuid::now_v7().to_string());

    if let Ok(hv) = HeaderValue::from_str(&req_id) {
        req.headers_mut().insert(X_REQUEST_ID.clone(), hv);
    }

    let mut res = next.run(req).await;
    if let Ok(hv) = HeaderValue::from_str(&req_id) {
        res.headers_mut().insert(X_REQUEST_ID.clone(), hv);
    }
    res
}

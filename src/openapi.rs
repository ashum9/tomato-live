use utoipa::{
    openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme},
    Modify, OpenApi,
};

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "bearer_auth",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .build(),
                ),
            );
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Tomato Live API",
        version = "1.0.0",
        description = "High-concurrency Rust order dispatch, live SSE/WS tracking, H3 surge pricing, 2-order route batching, GCRA rate limiting, and grounded AI support backend."
    ),
    modifiers(&SecurityAddon),
    paths(
        crate::modules::auth::register,
        crate::modules::auth::login,
        crate::modules::eval::create_eval_actors,
        crate::modules::eval::trigger_demo_burst,
        crate::modules::orders::create_order,
        crate::modules::orders::get_order,
        crate::modules::orders::update_order_status,
        crate::modules::riders::update_rider_location,
        crate::modules::riders::get_rider_offers,
        crate::modules::riders::accept_offer,
        crate::modules::riders::reject_offer,
        crate::modules::riders::get_rider_route,
        crate::modules::payments::payment_webhook,
        crate::modules::realtime::track_order_sse,
        crate::modules::support::ask_support,
        crate::modules::ops::readyz,
        crate::modules::ops::get_surge_zones,
        crate::modules::ops::get_invariants,
        crate::modules::ops::get_batches,
        crate::modules::ops::get_delays,
        crate::modules::ops::get_order_dispatch_log,
    ),
    components(schemas(
        crate::error::ErrorEnvelope,
        crate::error::ErrorBody,
        crate::domain::order_fsm::OrderStatus,
        crate::domain::order_fsm::Role,
        crate::domain::geo_eta::LatLngPoint,
        crate::domain::geo_eta::RouteStop,
        crate::domain::surge::SurgeCell,
        crate::domain::surge::RebalanceRecommendation,
        crate::domain::delay_classifier::DelayClassification,
        crate::modules::auth::RegisterRequest,
        crate::modules::auth::LoginRequest,
        crate::modules::auth::AuthResponse,
        crate::modules::eval::NearCoords,
        crate::modules::eval::EvalActorsRequest,
        crate::modules::eval::EvalRiderActor,
        crate::modules::eval::EvalBasicActor,
        crate::modules::eval::EvalActorsResponse,
        crate::modules::eval::DemoBurstResponse,
        crate::modules::orders::OrderResponse,
        crate::modules::orders::UpdateStatusRequest,
        crate::modules::riders::LocationPingResponse,
        crate::modules::riders::RiderOfferItem,
        crate::modules::riders::RiderOffersResponse,
        crate::modules::riders::AcceptOfferResponse,
        crate::modules::riders::RejectOfferResponse,
        crate::modules::riders::RiderRouteResponse,
        crate::modules::payments::PaymentWebhookData,
        crate::modules::payments::PaymentWebhookPayload,
        crate::modules::payments::PaymentWebhookAck,
        crate::modules::support::ToolCallTrace,
        crate::modules::support::SupportAskResponse,
        crate::modules::ops::HealthResponse,
        crate::modules::ops::SurgeResponse,
        crate::modules::ops::InvariantsResponse,
    ))
)]
pub struct ApiDoc;

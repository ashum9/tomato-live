use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

pub const ROAD_TORTUOSITY: f64 = 1.32;
pub const DEFAULT_SPEED_MPS: f64 = 6.94; // ~25 km/h urban prior
pub const MIN_SPEED_MPS: f64 = 2.0;
pub const MAX_SPEED_MPS: f64 = 18.0;
pub const PICKUP_DWELL_SAME_RESTAURANT_S: f64 = 10.0;
pub const PICKUP_DWELL_OTHER_RESTAURANT_S: f64 = 30.0;
pub const DROPOFF_DWELL_S: f64 = 20.0;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
pub struct LatLngPoint {
    pub lat: f64,
    pub lng: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RouteStop {
    pub order_id: Uuid,
    /// "PICKUP" or "DROPOFF"
    pub stop_type: String,
    pub lat: f64,
    pub lng: f64,
    #[serde(default)]
    pub eta_seconds: i32,
}

#[derive(Debug, Clone, Default)]
pub struct OrderEtaResult {
    pub pickup_eta_seconds: Option<i32>,
    pub dropoff_eta_seconds: Option<i32>,
    pub stops_ahead_dropoff: usize,
}

pub fn validate_lat_lng(lat: f64, lng: f64) -> bool {
    lat.is_finite()
        && lng.is_finite()
        && (-85.05112878..=85.05112878).contains(&lat)
        && (-180.0..=180.0).contains(&lng)
}

/// Great-circle Haversine distance in meters.
pub fn haversine_meters(lat1: f64, lng1: f64, lat2: f64, lng2: f64) -> f64 {
    const R: f64 = 6_371_000.0;
    let dlat = (lat2 - lat1).to_radians();
    let dlng = (lng2 - lng1).to_radians();
    let rlat1 = lat1.to_radians();
    let rlat2 = lat2.to_radians();
    let a = (dlat / 2.0).sin().powi(2) + rlat1.cos() * rlat2.cos() * (dlng / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().min(1.0).asin();
    R * c
}

pub fn road_distance_meters(lat1: f64, lng1: f64, lat2: f64, lng2: f64) -> f64 {
    haversine_meters(lat1, lng1, lat2, lng2) * ROAD_TORTUOSITY
}

pub fn effective_speed_mps(ema_speed_mps: f64, surge_multiplier: f64) -> f64 {
    let base = if ema_speed_mps.is_finite() {
        ema_speed_mps.clamp(MIN_SPEED_MPS, MAX_SPEED_MPS)
    } else {
        DEFAULT_SPEED_MPS
    };
    let congestion = 1.0 + 0.15 * (surge_multiplier.max(1.0) - 1.0);
    (base / congestion).max(MIN_SPEED_MPS)
}

/// EMA speed smoothing with stationary regression so red lights don't blow ETA to infinity.
pub fn update_ema_speed(
    prev_ema_mps: f64,
    prev_lat: f64,
    prev_lng: f64,
    new_lat: f64,
    new_lng: f64,
    dt_secs: f64,
) -> f64 {
    let prev = if prev_ema_mps.is_finite() && prev_ema_mps > 0.0 {
        prev_ema_mps.clamp(MIN_SPEED_MPS, MAX_SPEED_MPS)
    } else {
        DEFAULT_SPEED_MPS
    };
    if !(1.0..=30.0).contains(&dt_secs) {
        return prev;
    }
    let dist_m = haversine_meters(prev_lat, prev_lng, new_lat, new_lng);
    if dist_m >= 5.0 {
        let inst = ((dist_m * ROAD_TORTUOSITY) / dt_secs).clamp(MIN_SPEED_MPS, MAX_SPEED_MPS);
        0.30 * inst + 0.70 * prev
    } else if dt_secs > 15.0 {
        0.15 * DEFAULT_SPEED_MPS + 0.85 * prev
    } else {
        prev
    }
}

/// Normalized local-tangent direction vector (dx=east, dy=north) for bearing alignment.
pub fn unit_direction(lat1: f64, lng1: f64, lat2: f64, lng2: f64) -> Option<(f64, f64)> {
    let avg_lat_rad = ((lat1 + lat2) * 0.5).to_radians();
    let dx = (lng2 - lng1) * avg_lat_rad.cos();
    let dy = lat2 - lat1;
    let norm = (dx * dx + dy * dy).sqrt();
    if norm < 1e-7 {
        None
    } else {
        Some((dx / norm, dy / norm))
    }
}

/// Single-order ETA in integer seconds from current rider position.
pub fn single_order_eta_seconds(
    rider_lat: f64,
    rider_lng: f64,
    pickup_lat: f64,
    pickup_lng: f64,
    dropoff_lat: f64,
    dropoff_lng: f64,
    already_picked_up: bool,
    ema_speed_mps: f64,
    surge_multiplier: f64,
) -> (Option<i32>, i32) {
    let speed = effective_speed_mps(ema_speed_mps, surge_multiplier);
    if already_picked_up {
        let travel = road_distance_meters(rider_lat, rider_lng, dropoff_lat, dropoff_lng) / speed;
        (None, travel.round().max(1.0) as i32)
    } else {
        let leg1 = road_distance_meters(rider_lat, rider_lng, pickup_lat, pickup_lng) / speed;
        let leg2 = road_distance_meters(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng) / speed;
        let total = leg1 + PICKUP_DWELL_OTHER_RESTAURANT_S + leg2;
        (
            Some(leg1.round().max(1.0) as i32),
            total.round().max(1.0) as i32,
        )
    }
}

/// Recursive multi-stop ETA solver — handles 1-order and 2-order batched routes identically.
/// Updates each stop's `eta_seconds` in-place and returns per-order ETA map.
pub fn compute_multistop_etas(
    rider_lat: f64,
    rider_lng: f64,
    stops: &mut [RouteStop],
    ema_speed_mps: f64,
    surge_multiplier: f64,
) -> std::collections::HashMap<Uuid, OrderEtaResult> {
    let speed = effective_speed_mps(ema_speed_mps, surge_multiplier);
    let mut cur_lat = rider_lat;
    let mut cur_lng = rider_lng;
    let mut t = 0.0f64;
    let mut results: std::collections::HashMap<Uuid, OrderEtaResult> =
        std::collections::HashMap::new();

    for (idx, stop) in stops.iter_mut().enumerate() {
        let travel = road_distance_meters(cur_lat, cur_lng, stop.lat, stop.lng) / speed;
        let arrive = t + travel;
        stop.eta_seconds = arrive.round().max(0.0) as i32;

        let entry = results.entry(stop.order_id).or_default();
        if stop.stop_type == "PICKUP" {
            entry.pickup_eta_seconds = Some(stop.eta_seconds);
            let same_place = haversine_meters(cur_lat, cur_lng, stop.lat, stop.lng) < 30.0;
            let dwell = if idx > 0 && same_place {
                PICKUP_DWELL_SAME_RESTAURANT_S
            } else {
                PICKUP_DWELL_OTHER_RESTAURANT_S
            };
            t = arrive + dwell;
        } else {
            entry.dropoff_eta_seconds = Some(stop.eta_seconds);
            entry.stops_ahead_dropoff = idx;
            t = arrive + DROPOFF_DWELL_S;
        }
        cur_lat = stop.lat;
        cur_lng = stop.lng;
    }

    results
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eta_strictly_decreases_as_rider_approaches() {
        let (_, eta_far) = single_order_eta_seconds(
            12.9716, 77.5946, 12.9750, 77.5980, 12.9850, 77.6100, true, 6.94, 1.0,
        );
        let (_, eta_mid) = single_order_eta_seconds(
            12.9780, 77.6020, 12.9750, 77.5980, 12.9850, 77.6100, true, 6.94, 1.0,
        );
        let (_, eta_near) = single_order_eta_seconds(
            12.9835, 77.6085, 12.9750, 77.5980, 12.9850, 77.6100, true, 6.94, 1.0,
        );
        assert!(eta_far > eta_mid && eta_mid > eta_near);
    }
}

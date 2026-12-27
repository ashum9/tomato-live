use uuid::Uuid;

use crate::domain::geo_eta::{
    compute_multistop_etas, effective_speed_mps, haversine_meters, road_distance_meters,
    unit_direction, RouteStop,
};

pub const MAX_DETOUR_O1_SECS: f64 = 480.0; // 8 min
pub const MAX_DETOUR_O2_SECS: f64 = 600.0; // 10 min
pub const MAX_ADDED_DISTANCE_M: f64 = 3_000.0; // 3 km
pub const MAX_FRESHNESS_BAG_SECS: f64 = 1_800.0; // 30 min
pub const MIN_CORRIDOR_COSINE: f64 = 0.25; // <= 75 deg divergence
pub const SHORT_HOP_DROPOFF_M: f64 = 1_200.0;

#[derive(Debug, Clone)]
pub struct ActiveOrderGeo {
    pub order_id: Uuid,
    pub already_picked_up: bool,
    pub pickup_lat: f64,
    pub pickup_lng: f64,
    pub dropoff_lat: f64,
    pub dropoff_lng: f64,
}

#[derive(Debug, Clone)]
pub struct NewOrderGeo {
    pub order_id: Uuid,
    pub pickup_lat: f64,
    pub pickup_lng: f64,
    pub dropoff_lat: f64,
    pub dropoff_lng: f64,
}

#[derive(Debug, Clone)]
pub struct BatchEvaluation {
    pub proposed_route: Vec<RouteStop>,
    pub cost_score: f64,
    pub detour_o1_secs: i32,
    pub detour_o2_secs: i32,
    pub detour_meters: i32,
    pub meters_saved: i32,
}

#[derive(Debug, Clone)]
pub enum BatchRejectReason {
    ProximityGateFailed,
    BearingMismatch,
    DetourExceeded,
    FreshnessSlaBreach,
    NoFeasiblePermutation,
}

impl BatchRejectReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            BatchRejectReason::ProximityGateFailed => "BATCH_PROXIMITY_FAILED",
            BatchRejectReason::BearingMismatch => "BEARING_MISMATCH",
            BatchRejectReason::DetourExceeded => "DETOUR_EXCEEDED",
            BatchRejectReason::FreshnessSlaBreach => "FRESHNESS_SLA_BREACH",
            BatchRejectReason::NoFeasiblePermutation => "BATCH_NO_FEASIBLE_ROUTE",
        }
    }
}

/// Evaluates whether a rider carrying active order O1 can optimally batch order O2.
/// Enumerates all precedence-valid stop permutations (6 if O1 not picked up, 3 if O1 picked up).
pub fn evaluate_two_order_batch(
    rider_lat: f64,
    rider_lng: f64,
    ema_speed_mps: f64,
    surge_multiplier: f64,
    o1: &ActiveOrderGeo,
    o2: &NewOrderGeo,
) -> Result<BatchEvaluation, BatchRejectReason> {
    // 1. Spatial proximity gate
    let p1_p2 = haversine_meters(o1.pickup_lat, o1.pickup_lng, o2.pickup_lat, o2.pickup_lng);
    let d1_p2 = haversine_meters(
        o1.dropoff_lat,
        o1.dropoff_lng,
        o2.pickup_lat,
        o2.pickup_lng,
    );
    let r_p2 = haversine_meters(rider_lat, rider_lng, o2.pickup_lat, o2.pickup_lng);

    let proximity_ok = if o1.already_picked_up {
        r_p2 <= 1_200.0 || d1_p2 <= 1_500.0
    } else {
        p1_p2 <= 1_500.0 || d1_p2 <= 1_500.0
    };
    if !proximity_ok {
        return Err(BatchRejectReason::ProximityGateFailed);
    }

    // 2. Compute solo baselines
    let speed = effective_speed_mps(ema_speed_mps, surge_multiplier);
    let (solo_o1_stops, solo_o1_dist) = if o1.already_picked_up {
        (
            vec![RouteStop {
                order_id: o1.order_id,
                stop_type: "DROPOFF".to_string(),
                lat: o1.dropoff_lat,
                lng: o1.dropoff_lng,
                eta_seconds: 0,
            }],
            road_distance_meters(rider_lat, rider_lng, o1.dropoff_lat, o1.dropoff_lng),
        )
    } else {
        (
            vec![
                RouteStop {
                    order_id: o1.order_id,
                    stop_type: "PICKUP".to_string(),
                    lat: o1.pickup_lat,
                    lng: o1.pickup_lng,
                    eta_seconds: 0,
                },
                RouteStop {
                    order_id: o1.order_id,
                    stop_type: "DROPOFF".to_string(),
                    lat: o1.dropoff_lat,
                    lng: o1.dropoff_lng,
                    eta_seconds: 0,
                },
            ],
            road_distance_meters(rider_lat, rider_lng, o1.pickup_lat, o1.pickup_lng)
                + road_distance_meters(o1.pickup_lat, o1.pickup_lng, o1.dropoff_lat, o1.dropoff_lng),
        )
    };
    let mut solo_o1_mut = solo_o1_stops;
    let solo_o1_etas = compute_multistop_etas(
        rider_lat,
        rider_lng,
        &mut solo_o1_mut,
        ema_speed_mps,
        surge_multiplier,
    );
    let t_solo_o1 = solo_o1_etas
        .get(&o1.order_id)
        .and_then(|r| r.dropoff_eta_seconds)
        .unwrap_or(0) as f64;

    let mut solo_o2_stops = vec![
        RouteStop {
            order_id: o2.order_id,
            stop_type: "PICKUP".to_string(),
            lat: o2.pickup_lat,
            lng: o2.pickup_lng,
            eta_seconds: 0,
        },
        RouteStop {
            order_id: o2.order_id,
            stop_type: "DROPOFF".to_string(),
            lat: o2.dropoff_lat,
            lng: o2.dropoff_lng,
            eta_seconds: 0,
        },
    ];
    let solo_o2_etas = compute_multistop_etas(
        rider_lat,
        rider_lng,
        &mut solo_o2_stops,
        ema_speed_mps,
        surge_multiplier,
    );
    let t_solo_o2 = solo_o2_etas
        .get(&o2.order_id)
        .and_then(|r| r.dropoff_eta_seconds)
        .unwrap_or(0) as f64;
    let direct_o2_dist =
        road_distance_meters(o2.pickup_lat, o2.pickup_lng, o2.dropoff_lat, o2.dropoff_lng);
    let t_direct_o2 = direct_o2_dist / speed;

    // Precompute stop templates
    let p1 = RouteStop {
        order_id: o1.order_id,
        stop_type: "PICKUP".to_string(),
        lat: o1.pickup_lat,
        lng: o1.pickup_lng,
        eta_seconds: 0,
    };
    let d1 = RouteStop {
        order_id: o1.order_id,
        stop_type: "DROPOFF".to_string(),
        lat: o1.dropoff_lat,
        lng: o1.dropoff_lng,
        eta_seconds: 0,
    };
    let p2 = RouteStop {
        order_id: o2.order_id,
        stop_type: "PICKUP".to_string(),
        lat: o2.pickup_lat,
        lng: o2.pickup_lng,
        eta_seconds: 0,
    };
    let d2 = RouteStop {
        order_id: o2.order_id,
        stop_type: "DROPOFF".to_string(),
        lat: o2.dropoff_lat,
        lng: o2.dropoff_lng,
        eta_seconds: 0,
    };

    // Bearing alignment check for overlapping-in-bag routes
    let drop_dist = haversine_meters(
        o1.dropoff_lat,
        o1.dropoff_lng,
        o2.dropoff_lat,
        o2.dropoff_lng,
    );
    let bearing_aligned = if drop_dist <= SHORT_HOP_DROPOFF_M {
        true
    } else {
        match (
            unit_direction(o1.pickup_lat, o1.pickup_lng, o1.dropoff_lat, o1.dropoff_lng),
            unit_direction(o2.pickup_lat, o2.pickup_lng, o2.dropoff_lat, o2.dropoff_lng),
        ) {
            (Some(u1), Some(u2)) => (u1.0 * u2.0 + u1.1 * u2.1) >= MIN_CORRIDOR_COSINE,
            _ => true,
        }
    };

    // All precedence-valid permutations: (stops, overlaps_in_bag)
    let candidates: Vec<(Vec<RouteStop>, bool)> = if o1.already_picked_up {
        vec![
            (vec![p2.clone(), d1.clone(), d2.clone()], true),
            (vec![p2.clone(), d2.clone(), d1.clone()], true),
            (vec![d1.clone(), p2.clone(), d2.clone()], false),
        ]
    } else {
        vec![
            (vec![p1.clone(), p2.clone(), d1.clone(), d2.clone()], true),
            (vec![p1.clone(), p2.clone(), d2.clone(), d1.clone()], true),
            (vec![p2.clone(), p1.clone(), d1.clone(), d2.clone()], true),
            (vec![p2.clone(), p1.clone(), d2.clone(), d1.clone()], true),
            (vec![p1.clone(), d1.clone(), p2.clone(), d2.clone()], false),
            (vec![p2.clone(), d2.clone(), p1.clone(), d1.clone()], false),
        ]
    };

    let mut saw_bearing_reject = false;
    let mut saw_detour_reject = false;
    let mut saw_freshness_reject = false;
    let mut best: Option<(f64, BatchEvaluation)> = None;

    for (mut route, overlaps) in candidates {
        if overlaps && !bearing_aligned {
            saw_bearing_reject = true;
            continue;
        }

        let etas = compute_multistop_etas(
            rider_lat,
            rider_lng,
            &mut route,
            ema_speed_mps,
            surge_multiplier,
        );
        let o1_eta = etas.get(&o1.order_id);
        let o2_eta = etas.get(&o2.order_id);
        let t_o1 = o1_eta.and_then(|e| e.dropoff_eta_seconds).unwrap_or(0) as f64;
        let t_o2 = o2_eta.and_then(|e| e.dropoff_eta_seconds).unwrap_or(0) as f64;

        let detour_o1 = (t_o1 - t_solo_o1).max(0.0);
        let detour_o2 = (t_o2 - t_solo_o2).max(0.0);

        // Compute total route distance
        let mut total_dist = 0.0f64;
        let mut clat = rider_lat;
        let mut clng = rider_lng;
        for s in &route {
            total_dist += road_distance_meters(clat, clng, s.lat, s.lng);
            clat = s.lat;
            clng = s.lng;
        }
        let added_dist = total_dist - solo_o1_dist;

        if detour_o1 > MAX_DETOUR_O1_SECS
            || detour_o2 > MAX_DETOUR_O2_SECS
            || added_dist > MAX_ADDED_DISTANCE_M
        {
            saw_detour_reject = true;
            continue;
        }

        // Freshness bag-hold SLA
        let bag_hold_o1 = if o1.already_picked_up {
            t_o1
        } else {
            t_o1 - o1_eta.and_then(|e| e.pickup_eta_seconds).unwrap_or(0) as f64
        };
        let bag_hold_o2 = t_o2 - o2_eta.and_then(|e| e.pickup_eta_seconds).unwrap_or(0) as f64;
        if bag_hold_o1 > MAX_FRESHNESS_BAG_SECS || bag_hold_o2 > MAX_FRESHNESS_BAG_SECS {
            saw_freshness_reject = true;
            continue;
        }

        // Unified objective J(pi) minimizing combined ETA with extra O1 detour penalty
        let j = t_o1 + t_o2 + 1.5 * detour_o1;

        let t_total = t_o1.max(t_o2);
        let marginal_t = t_total - t_solo_o1 - t_direct_o2;
        let synergy = if p1_p2 <= 500.0 || d1_p2 <= 800.0 {
            60.0 + 90.0 * (surge_multiplier.max(1.0) - 1.0)
        } else {
            0.0
        };
        let cost_score = marginal_t + 1.2 * detour_o1 - synergy;
        let solo_combined_dist = solo_o1_dist
            + road_distance_meters(rider_lat, rider_lng, o2.pickup_lat, o2.pickup_lng)
            + direct_o2_dist;
        let meters_saved = (solo_combined_dist - total_dist).round().max(0.0) as i32;

        if best.as_ref().map(|(bj, _)| j < *bj).unwrap_or(true) {
            best = Some((
                j,
                BatchEvaluation {
                    proposed_route: route,
                    cost_score,
                    detour_o1_secs: detour_o1.round() as i32,
                    detour_o2_secs: detour_o2.round() as i32,
                    detour_meters: added_dist.round().max(0.0) as i32,
                    meters_saved,
                },
            ));
        }
    }

    match best {
        Some((_, eval)) => Ok(eval),
        None if saw_detour_reject => Err(BatchRejectReason::DetourExceeded),
        None if saw_bearing_reject => Err(BatchRejectReason::BearingMismatch),
        None if saw_freshness_reject => Err(BatchRejectReason::FreshnessSlaBreach),
        None => Err(BatchRejectReason::NoFeasiblePermutation),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatible_same_direction_orders_batch_cleanly() {
        let o1 = ActiveOrderGeo {
            order_id: Uuid::now_v7(),
            already_picked_up: false,
            pickup_lat: 12.9716,
            pickup_lng: 77.5946,
            dropoff_lat: 12.9810,
            dropoff_lng: 77.6040,
        };
        let o2 = NewOrderGeo {
            order_id: Uuid::now_v7(),
            pickup_lat: 12.9722,
            pickup_lng: 77.5951,
            dropoff_lat: 12.9825,
            dropoff_lng: 77.6050,
        };
        let res = evaluate_two_order_batch(12.9710, 77.5940, 6.94, 1.5, &o1, &o2);
        assert!(res.is_ok(), "Expected compatible orders to batch: {res:?}");
        let eval = res.unwrap();
        assert_eq!(eval.proposed_route.len(), 4);
        assert!(eval.meters_saved > 0);
    }

    #[test]
    fn opposite_direction_distant_orders_reject_overlapping_batch() {
        let o1 = ActiveOrderGeo {
            order_id: Uuid::now_v7(),
            already_picked_up: true,
            pickup_lat: 12.9716,
            pickup_lng: 77.5946,
            dropoff_lat: 13.0050, // far north
            dropoff_lng: 77.5946,
        };
        let o2 = NewOrderGeo {
            order_id: Uuid::now_v7(),
            pickup_lat: 12.9718,
            pickup_lng: 77.5948,
            dropoff_lat: 12.9380, // far south
            dropoff_lng: 77.5946,
        };
        let res = evaluate_two_order_batch(12.9720, 77.5948, 6.94, 1.0, &o1, &o2);
        assert!(res.is_err());
    }
}

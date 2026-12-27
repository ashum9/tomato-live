use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DelayClassification {
    pub is_delayed: bool,
    pub primary_reason: String,
    pub secondary_reasons: Vec<String>,
    /// LOW | MEDIUM | HIGH | CRITICAL
    pub severity: String,
    pub delay_minutes: i32,
    pub ops_summary: String,
    pub recommended_ops_action: String,
    pub metrics: Value,
}

#[derive(Debug, Clone)]
pub struct DelayInput {
    pub status: String,
    pub payment_status: String,
    pub has_rider: bool,
    pub rider_online: bool,
    pub is_batched: bool,
    pub surge_multiplier: f64,
    pub eta_seconds: Option<i32>,
    pub expired_offers_count: i64,
    pub declined_offers_count: i64,
    pub placed_at: DateTime<Utc>,
    pub paid_at: Option<DateTime<Utc>>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub ready_at: Option<DateTime<Utc>>,
    pub assigned_at: Option<DateTime<Utc>>,
    pub picked_up_at: Option<DateTime<Utc>>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub now: DateTime<Utc>,
}

/// Deterministic SLA-driven delay classifier matching canonical ops taxonomy.
pub fn classify_delay(input: &DelayInput) -> DelayClassification {
    let secs_between = |a: DateTime<Utc>, b: DateTime<Utc>| -> i64 { (b - a).num_seconds().max(0) };

    let payment_wait_s = input
        .paid_at
        .map(|p| secs_between(input.placed_at, p))
        .unwrap_or_else(|| {
            if input.status == "PLACED" && input.payment_status != "SUCCEEDED" {
                secs_between(input.placed_at, input.now)
            } else {
                0
            }
        });
    let accept_wait_s = match (input.paid_at, input.accepted_at) {
        (Some(p), Some(a)) => secs_between(p, a),
        (Some(p), None) => secs_between(p, input.now),
        _ => 0,
    };
    let prep_time_s = match (input.accepted_at, input.ready_at) {
        (Some(a), Some(r)) => secs_between(a, r),
        (Some(a), None) if input.status == "ACCEPTED" => secs_between(a, input.now),
        _ => 0,
    };
    let dispatch_wait_s = match (input.ready_at, input.assigned_at) {
        (Some(r), Some(asg)) => secs_between(r, asg),
        (Some(r), None) if input.status == "READY" => secs_between(r, input.now),
        _ => 0,
    };
    let pickup_wait_s = match (input.assigned_at, input.picked_up_at) {
        (Some(asg), Some(pu)) => secs_between(asg, pu),
        (Some(asg), None) if input.status == "READY" => secs_between(asg, input.now),
        _ => 0,
    };
    let transit_s = match (input.picked_up_at, input.delivered_at) {
        (Some(pu), Some(d)) => secs_between(pu, d),
        (Some(pu), None) if input.status == "PICKED_UP" => secs_between(pu, input.now),
        _ => 0,
    };

    let mut secondary = Vec::new();
    if input.surge_multiplier >= 1.25 {
        secondary.push("SURGE_HIGH_DEMAND".to_string());
    }
    if input.is_batched {
        secondary.push("BATCHING_DETOUR_DELAY".to_string());
    }

    let (is_delayed, primary, severity, delay_secs, summary, action) =
        if input.status == "CANCELLED" {
            (
                false,
                "ORDER_CANCELLED",
                "LOW",
                0,
                "Order was cancelled.".to_string(),
                "NONE",
            )
        } else if input.status == "DELIVERED" {
            let total = secs_between(
                input.placed_at,
                input.delivered_at.unwrap_or(input.now),
            );
            if total > 2400 {
                (
                    true,
                    "RIDER_TRANSIT_DELAY",
                    "MEDIUM",
                    total - 2400,
                    format!("Delivered in {} min (above 40 min target).", total / 60),
                    "ISSUE_LATE_CREDIT",
                )
            } else {
                (
                    false,
                    "NO_DELAY",
                    "LOW",
                    0,
                    format!("Order delivered on time in {} min.", total / 60),
                    "NONE",
                )
            }
        } else if input.status == "PLACED" && input.payment_status != "SUCCEEDED" {
            let delayed = payment_wait_s > 120;
            (
                delayed,
                "PAYMENT_PENDING",
                if delayed { "MEDIUM" } else { "LOW" },
                payment_wait_s,
                format!(
                    "Order is awaiting payment confirmation ({}s elapsed).",
                    payment_wait_s
                ),
                "NONE",
            )
        } else if input.status == "PLACED" && accept_wait_s > 120 {
            (
                true,
                "RESTAURANT_ACCEPTANCE_DELAY",
                "HIGH",
                accept_wait_s - 120,
                format!("Paid order waiting {}s for restaurant acceptance.", accept_wait_s),
                "CONTACT_RESTAURANT",
            )
        } else if input.status == "ACCEPTED" && prep_time_s > 900 {
            (
                true,
                "RESTAURANT_PREP_DELAY",
                "HIGH",
                prep_time_s - 900,
                format!("Kitchen prep has taken {}s (above 15 min SLA).", prep_time_s),
                "CONTACT_RESTAURANT",
            )
        } else if input.has_rider
            && !input.rider_online
            && matches!(input.status.as_str(), "READY" | "PICKED_UP")
        {
            (
                true,
                "RIDER_OFFLINE_DURING_DELIVERY",
                "CRITICAL",
                pickup_wait_s.max(transit_s).max(60),
                "Assigned rider GPS heartbeat is stale (>60s offline).".to_string(),
                "TRIGGER_MANUAL_REASSIGN",
            )
        } else if input.status == "READY" && !input.has_rider {
            let delayed = dispatch_wait_s >= 30 || input.expired_offers_count > 0;
            let sev = if dispatch_wait_s > 180 || input.expired_offers_count >= 3 {
                "HIGH"
            } else if delayed {
                "MEDIUM"
            } else {
                "LOW"
            };
            let primary = if input.surge_multiplier >= 1.5 && dispatch_wait_s >= 30 {
                "SURGE_HIGH_DEMAND"
            } else if delayed {
                "RIDER_DISPATCH_DELAY"
            } else {
                "NO_DELAY"
            };
            (
                delayed,
                primary,
                sev,
                dispatch_wait_s,
                format!(
                    "Order is READY awaiting rider ({}s waiting; {} expired, {} declined offers; {:.2}x surge).",
                    dispatch_wait_s, input.expired_offers_count, input.declined_offers_count, input.surge_multiplier
                ),
                if delayed {
                    "EXPAND_DISPATCH_RADIUS"
                } else {
                    "NONE"
                },
            )
        } else if input.status == "READY" && input.has_rider && pickup_wait_s > 480 {
            (
                true,
                "RIDER_PICKUP_DELAY",
                "MEDIUM",
                pickup_wait_s - 480,
                format!("Assigned rider has not picked up after {}s.", pickup_wait_s),
                "TRIGGER_MANUAL_REASSIGN",
            )
        } else if input.status == "PICKED_UP"
            && transit_s > (input.eta_seconds.unwrap_or(900) as i64 + 300)
        {
            let over = transit_s - input.eta_seconds.unwrap_or(900) as i64;
            (
                true,
                if input.is_batched {
                    "BATCHING_DETOUR_DELAY"
                } else {
                    "RIDER_TRANSIT_DELAY"
                },
                "MEDIUM",
                over,
                format!("In transit for {}s (exceeding ETA estimate).", transit_s),
                "ISSUE_LATE_CREDIT",
            )
        } else {
            (
                false,
                "NO_DELAY",
                "LOW",
                0,
                format!("Order is currently {} and progressing on track.", input.status),
                "NONE",
            )
        };

    // Deduplicate secondary reasons and drop primary if repeated
    secondary.retain(|r| r != primary);
    secondary.sort();
    secondary.dedup();

    DelayClassification {
        is_delayed,
        primary_reason: primary.to_string(),
        secondary_reasons: secondary,
        severity: severity.to_string(),
        delay_minutes: ((delay_secs as f64) / 60.0).ceil() as i32,
        ops_summary: summary,
        recommended_ops_action: action.to_string(),
        metrics: json!({
            "payment_wait_seconds": payment_wait_s,
            "restaurant_accept_seconds": accept_wait_s,
            "prep_time_seconds": prep_time_s,
            "dispatch_wait_seconds": dispatch_wait_s,
            "pickup_wait_seconds": pickup_wait_s,
            "transit_seconds": transit_s,
            "expired_offers_count": input.expired_offers_count,
            "declined_offers_count": input.declined_offers_count,
            "surge_multiplier": input.surge_multiplier,
            "is_batched": input.is_batched,
        }),
    }
}

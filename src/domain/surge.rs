use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use h3o::{CellIndex, LatLng, Resolution};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SurgeCell {
    pub h3_index: String,
    pub cell_id: i64,
    pub center_lat: f64,
    pub center_lng: f64,
    pub boundary: Vec<[f64; 2]>,
    pub raw_demand: f64,
    pub raw_supply: f64,
    pub smoothed_demand: f64,
    pub smoothed_supply: f64,
    pub ratio: f64,
    pub multiplier: f64,
    /// NORMAL | ELEVATED | HIGH | EXTREME
    pub tier: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RebalanceRecommendation {
    pub from_h3: String,
    pub to_h3: String,
    pub from_multiplier: f64,
    pub to_multiplier: f64,
    pub surplus_riders: i32,
}

#[derive(Debug, Clone, Default)]
pub struct SurgeSnapshot {
    pub cells: HashMap<i64, SurgeCell>,
    pub rebalance: Vec<RebalanceRecommendation>,
    pub updated_at: Option<DateTime<Utc>>,
    pub peak_multiplier: f64,
}

pub fn lat_lng_to_h3_i64(lat: f64, lng: f64) -> i64 {
    LatLng::new(lat, lng)
        .ok()
        .map(|ll| ll.to_cell(Resolution::Eight))
        .map(|c| u64::from(c) as i64)
        .unwrap_or(0)
}

pub fn surge_tier(mult: f64) -> &'static str {
    if mult >= 2.0 {
        "EXTREME"
    } else if mult >= 1.5 {
        "HIGH"
    } else if mult >= 1.15 {
        "ELEVATED"
    } else {
        "NORMAL"
    }
}

/// Concave bounded multiplier curve: 1.00x at rho <= 0.85, smoothly capped at 2.50x.
pub fn compute_raw_multiplier(ratio: f64) -> f64 {
    if ratio <= 0.85 {
        1.0
    } else {
        (1.0 + 0.55 * (1.0 + 2.2 * (ratio - 0.85)).ln()).clamp(1.0, 2.5)
    }
}

pub fn effective_search_radius_km(base_radius_km: f64, surge_multiplier: f64) -> f64 {
    base_radius_km * (1.0 + 0.6 * (surge_multiplier.max(1.0) - 1.0))
}

pub fn drain_penalty_secs(rider_cell_mult: f64, order_cell_mult: f64) -> f64 {
    120.0 * (rider_cell_mult - order_cell_mult).max(0.0)
}

pub fn order_dispatch_priority(surge_multiplier: f64, wait_secs: f64) -> f64 {
    100.0 * (surge_multiplier.max(1.0) - 1.0) + 2.0 * wait_secs.max(0.0)
}

pub fn rider_effective_supply(capacity: i32, active: i32, pending: i32) -> f64 {
    let free = (capacity - active - pending).max(0);
    if free == 0 {
        0.0
    } else if active == 0 {
        1.0 + 0.5 * (free - 1) as f64
    } else {
        0.5 * free as f64
    }
}

/// Drift-free H3 Res-8 1-ring spatial kernel surge snapshot computation.
pub fn compute_surge_snapshot(
    raw_demand: &HashMap<i64, f64>,
    raw_supply: &HashMap<i64, f64>,
    prev_snapshot: &SurgeSnapshot,
) -> SurgeSnapshot {
    let mut active_cells: HashSet<CellIndex> = HashSet::new();
    for (&k, &v) in raw_demand.iter() {
        if v > 0.0 && k != 0 {
            if let Ok(cell) = CellIndex::try_from(k as u64) {
                active_cells.insert(cell);
                for (n, _) in cell.grid_disk_distances::<Vec<_>>(1) {
                    active_cells.insert(n);
                }
            }
        }
    }
    for (&k, &v) in raw_supply.iter() {
        if v > 0.0 && k != 0 {
            if let Ok(cell) = CellIndex::try_from(k as u64) {
                active_cells.insert(cell);
            }
        }
    }

    let mut cells = HashMap::new();
    let mut peak = 1.0f64;

    for cell in active_cells {
        let cell_id = u64::from(cell) as i64;
        let d0 = *raw_demand.get(&cell_id).unwrap_or(&0.0);
        let s0 = *raw_supply.get(&cell_id).unwrap_or(&0.0);

        let mut d_smooth = d0;
        let mut s_smooth = s0;
        for (neighbor, dist) in cell.grid_disk_distances::<Vec<_>>(1) {
            if dist == 1 {
                let nid = u64::from(neighbor) as i64;
                d_smooth += 0.35 * *raw_demand.get(&nid).unwrap_or(&0.0);
                s_smooth += 0.35 * *raw_supply.get(&nid).unwrap_or(&0.0);
            }
        }

        let ratio = d_smooth / (s_smooth + 1.0);
        let m_raw = compute_raw_multiplier(ratio);
        let m_prev = prev_snapshot
            .cells
            .get(&cell_id)
            .map(|c| c.multiplier)
            .unwrap_or(1.0);
        let multiplier = ((0.6 * m_raw + 0.4 * m_prev) * 100.0).round() / 100.0;
        if multiplier > peak {
            peak = multiplier;
        }

        let center = LatLng::from(cell);
        let boundary = cell
            .boundary()
            .iter()
            .map(|p| [p.lat(), p.lng()])
            .collect::<Vec<_>>();

        cells.insert(
            cell_id,
            SurgeCell {
                h3_index: cell.to_string(),
                cell_id,
                center_lat: center.lat(),
                center_lng: center.lng(),
                boundary,
                raw_demand: (d0 * 100.0).round() / 100.0,
                raw_supply: (s0 * 100.0).round() / 100.0,
                smoothed_demand: (d_smooth * 100.0).round() / 100.0,
                smoothed_supply: (s_smooth * 100.0).round() / 100.0,
                ratio: (ratio * 100.0).round() / 100.0,
                multiplier,
                tier: surge_tier(multiplier).to_string(),
            },
        );
    }

    // Build rebalance recommendations pairing surplus calm cells with nearest surging hotspots.
    let hotspots: Vec<&SurgeCell> = cells.values().filter(|c| c.multiplier >= 1.35).collect();
    let surplus: Vec<&SurgeCell> = cells
        .values()
        .filter(|c| c.multiplier <= 1.05 && c.raw_supply >= 2.0 && c.raw_demand < c.raw_supply)
        .collect();
    let mut rebalance = Vec::new();
    for h in hotspots.iter().take(10) {
        if let Some(best_src) = surplus.iter().min_by(|a, b| {
            let da = crate::domain::geo_eta::haversine_meters(
                a.center_lat,
                a.center_lng,
                h.center_lat,
                h.center_lng,
            );
            let db = crate::domain::geo_eta::haversine_meters(
                b.center_lat,
                b.center_lng,
                h.center_lat,
                h.center_lng,
            );
            da.total_cmp(&db)
        }) {
            rebalance.push(RebalanceRecommendation {
                from_h3: best_src.h3_index.clone(),
                to_h3: h.h3_index.clone(),
                from_multiplier: best_src.multiplier,
                to_multiplier: h.multiplier,
                surplus_riders: ((best_src.raw_supply - best_src.raw_demand).max(1.0).floor())
                    as i32,
            });
        }
    }

    SurgeSnapshot {
        cells,
        rebalance,
        updated_at: Some(Utc::now()),
        peak_multiplier: peak,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn surge_curve_and_radius_expand_under_high_demand() {
        assert!((compute_raw_multiplier(0.5) - 1.0).abs() < 1e-6);
        let m_high = compute_raw_multiplier(3.0);
        assert!(m_high > 1.8 && m_high < 2.2);
        assert!((compute_raw_multiplier(100.0) - 2.5).abs() < 1e-6);
        assert!(effective_search_radius_km(3.0, 2.5) > 5.5);
    }
}

-- Tomato Live Partial Unique Invariant Indexes & Hot-Path Performance Indexes

-- IRONCLAD ZERO DOUBLE-ASSIGNMENT & ZERO DOUBLE-OFFER INDEXES
-- Even under extreme concurrent workers/accepts, PostgreSQL B-tree uniqueness physically forbids duplicates.
CREATE UNIQUE INDEX IF NOT EXISTS uq_one_pending_offer_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'PENDING';

CREATE UNIQUE INDEX IF NOT EXISTS uq_one_accepted_offer_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'ACCEPTED';

CREATE UNIQUE INDEX IF NOT EXISTS uq_one_pending_offer_per_rider
    ON dispatch_offers (rider_id)
    WHERE status = 'PENDING';

-- Hot-path offer expiry & round exclusion lookups
CREATE INDEX IF NOT EXISTS idx_offers_pending_expiry
    ON dispatch_offers (expires_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_offers_order_round_rider
    ON dispatch_offers (order_id, round_number, rider_id);

CREATE INDEX IF NOT EXISTS idx_offers_rider_pending
    ON dispatch_offers (rider_id, created_at DESC)
    WHERE status = 'PENDING';

-- Active orders & reconciler scans
CREATE INDEX IF NOT EXISTS idx_orders_active_rider
    ON orders (rider_id)
    WHERE status IN ('READY', 'PICKED_UP') AND rider_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_orders_unassigned_ready
    ON orders (ready_at ASC)
    WHERE status = 'READY' AND rider_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_orders_customer_created
    ON orders (customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_restaurant_created
    ON orders (restaurant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_batch_group
    ON orders (batch_group_id)
    WHERE batch_group_id IS NOT NULL;

-- Route stops, audit logs, events, delays
CREATE INDEX IF NOT EXISTS idx_route_stops_rider_pending
    ON rider_route_stops (rider_id, sequence_index ASC)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_dispatch_decisions_order
    ON dispatch_decisions (order_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_order_events_order_id
    ON order_events (order_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_delay_classifications_created
    ON order_delay_classifications (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_delay_classifications_order
    ON order_delay_classifications (order_id, created_at DESC);

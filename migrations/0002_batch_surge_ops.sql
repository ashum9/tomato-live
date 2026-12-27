-- Tomato Live Batching, Explainable Dispatch X-Ray, Events & Ops Delay Classification

CREATE TABLE IF NOT EXISTS rider_route_stops (
    id             UUID PRIMARY KEY,
    rider_id       UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    order_id       UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    stop_type      TEXT NOT NULL CHECK (stop_type IN ('PICKUP', 'DROPOFF')),
    sequence_index INT NOT NULL,
    lat            DOUBLE PRECISION NOT NULL,
    lng            DOUBLE PRECISION NOT NULL,
    status         TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'COMPLETED', 'CANCELLED')),
    eta_seconds    INT,
    completed_at   TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, stop_type)
);

CREATE TABLE IF NOT EXISTS dispatch_decisions (
    id                     UUID PRIMARY KEY,
    order_id               UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    trigger_reason         TEXT NOT NULL,
    round_number           INT NOT NULL,
    surge_multiplier       DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    search_radius_km       DOUBLE PRECISION NOT NULL DEFAULT 3.0,
    selected_rider_id      UUID REFERENCES riders(id),
    offer_id               UUID REFERENCES dispatch_offers(id),
    is_batched             BOOLEAN NOT NULL DEFAULT false,
    winner_score           DOUBLE PRECISION,
    winner_breakdown       JSONB,
    disqualified_candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
    decision_latency_us    BIGINT NOT NULL DEFAULT 0,
    outcome                TEXT NOT NULL, -- 'OFFERED' | 'WAITING_CAPACITY' | 'NO_RIDERS_ONLINE' | 'EXHAUSTED_RETRY' | 'SKIPPED'
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_events (
    id         BIGSERIAL PRIMARY KEY,
    order_id   UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    payload    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_delay_classifications (
    id                UUID PRIMARY KEY,
    order_id          UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    is_delayed        BOOLEAN NOT NULL,
    primary_reason    TEXT NOT NULL,
    secondary_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    severity          TEXT NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    delay_minutes     INT NOT NULL DEFAULT 0,
    ops_summary       TEXT NOT NULL,
    metrics           JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Tomato Live Core Schema (PostgreSQL 16)
-- Enforces mathematical invariants for capacity, payment idempotency, and order idempotency.

CREATE TABLE IF NOT EXISTS actors (
    id            UUID PRIMARY KEY,
    role          TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name          TEXT NOT NULL,
    email         TEXT UNIQUE,
    password_hash TEXT, -- Nullable for fast JWT-only eval actor bulk seeding
    default_lat   DOUBLE PRECISION,
    default_lng   DOUBLE PRECISION,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS riders (
    id                  UUID PRIMARY KEY REFERENCES actors(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    capacity            INT NOT NULL DEFAULT 2 CHECK (capacity >= 1),
    active_order_count  INT NOT NULL DEFAULT 0,
    pending_offer_count INT NOT NULL DEFAULT 0,
    is_online           BOOLEAN NOT NULL DEFAULT false,
    last_lat            DOUBLE PRECISION,
    last_lng            DOUBLE PRECISION,
    ema_speed_mps       DOUBLE PRECISION NOT NULL DEFAULT 6.94, -- 25 km/h cold-start prior
    last_seen_at        TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- IRONCLAD CAPACITY INVARIANT: physically forbids over-capacity under any concurrency
    CONSTRAINT chk_rider_capacity CHECK (
        active_order_count >= 0
        AND pending_offer_count >= 0
        AND pending_offer_count <= 1
        AND (active_order_count + pending_offer_count) <= capacity
    )
);

CREATE TABLE IF NOT EXISTS orders (
    id                     UUID PRIMARY KEY,
    customer_id            UUID NOT NULL REFERENCES actors(id),
    restaurant_id          UUID NOT NULL REFERENCES actors(id),
    rider_id               UUID REFERENCES riders(id),
    -- Exact 5-state FSM + CANCELLED (rider assignment keeps status='READY', sets dispatch_status='ASSIGNED')
    status                 TEXT NOT NULL CHECK (status IN (
        'PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'
    )) DEFAULT 'PLACED',
    dispatch_status        TEXT NOT NULL CHECK (dispatch_status IN (
        'NONE', 'SEARCHING', 'OFFERED', 'ASSIGNED', 'COMPLETED', 'CANCELLED'
    )) DEFAULT 'NONE',
    payment_status         TEXT NOT NULL CHECK (payment_status IN (
        'PENDING', 'SUCCEEDED', 'FAILED'
    )) DEFAULT 'PENDING',
    items                  JSONB NOT NULL DEFAULT '[]'::jsonb,
    total                  DOUBLE PRECISION NOT NULL CHECK (total >= 0),
    pickup_lat             DOUBLE PRECISION NOT NULL,
    pickup_lng             DOUBLE PRECISION NOT NULL,
    dropoff_lat            DOUBLE PRECISION NOT NULL,
    dropoff_lng            DOUBLE PRECISION NOT NULL,
    pickup_h3_cell         BIGINT NOT NULL DEFAULT 0,
    surge_multiplier       DOUBLE PRECISION NOT NULL DEFAULT 1.0 CHECK (surge_multiplier >= 1.0),
    is_batched             BOOLEAN NOT NULL DEFAULT false,
    batch_group_id         UUID,
    dispatch_round         INT NOT NULL DEFAULT 1,
    dispatch_attempts      INT NOT NULL DEFAULT 0,
    eta_seconds            INT,
    pickup_eta_seconds     INT,
    predicted_initial_eta_seconds INT,
    cancellation_reason    TEXT,
    -- Lifecycle timestamps for M7 delay diagnostics & Pattern A/B payment gate
    placed_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    paid_at                TIMESTAMPTZ,
    accepted_at            TIMESTAMPTZ,
    restaurant_accepted_at TIMESTAMPTZ,
    ready_at               TIMESTAMPTZ,
    assigned_at            TIMESTAMPTZ,
    picked_up_at           TIMESTAMPTZ,
    delivered_at           TIMESTAMPTZ,
    cancelled_at           TIMESTAMPTZ,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id                UUID PRIMARY KEY,
    order_id          UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id          UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status            TEXT NOT NULL CHECK (status IN (
        'PENDING', 'ACCEPTED', 'DECLINED', 'TIMED_OUT', 'CANCELLED'
    )) DEFAULT 'PENDING',
    offer_type        TEXT NOT NULL DEFAULT 'SINGLE' CHECK (offer_type IN ('SINGLE', 'BATCH_ADDON')),
    is_batched        BOOLEAN NOT NULL DEFAULT false,
    batch_group_id    UUID,
    round_number      INT NOT NULL DEFAULT 1,
    attempt_number    INT NOT NULL DEFAULT 1,
    score             DOUBLE PRECISION NOT NULL DEFAULT 0,
    surge_multiplier  DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    surge_bonus_cents INT NOT NULL DEFAULT 0,
    detour_seconds    INT NOT NULL DEFAULT 0,
    detour_meters     INT NOT NULL DEFAULT 0,
    proposed_route    JSONB,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    responded_at      TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS webhook_events (
    event_id     TEXT PRIMARY KEY,
    order_id     UUID REFERENCES orders(id),
    event_type   TEXT NOT NULL,
    amount       DOUBLE PRECISION,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    customer_id     UUID NOT NULL REFERENCES actors(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    order_id        UUID REFERENCES orders(id) ON DELETE CASCADE,
    response_status INT,
    response_body   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, idempotency_key)
);

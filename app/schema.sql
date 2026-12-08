-- OmniReserve schema. Applied at startup under a Postgres advisory lock so
-- two replicas starting together cannot race each other. Idempotent.

CREATE TABLE IF NOT EXISTS nodes (
    node_id   TEXT PRIMARY KEY,
    kind      TEXT NOT NULL CHECK (kind IN ('WAREHOUSE', 'STORE')),
    lat       DOUBLE PRECISION NOT NULL,
    lon       DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS skus (
    sku         TEXT PRIMARY KEY,
    price_minor BIGINT NOT NULL CHECK (price_minor >= 0)   -- integer minor units (paise/cents)
);

-- One row per (sku, node, shard). A normal SKU has one shard (shard 0).
-- A hot SKU can be split into N shard rows so concurrent reservations lock
-- different rows (Level 3). All counters are per shard; node totals are sums.
--
-- available is DERIVED: available = initial_qty - reserved - sold.
-- Online orders may only use available - safety_qty.
-- The CHECK constraints are the last line of defence: even a buggy code path
-- cannot commit an oversell or dip into safety stock.
CREATE TABLE IF NOT EXISTS stock (
    sku          TEXT     NOT NULL REFERENCES skus(sku),
    node_id      TEXT     NOT NULL REFERENCES nodes(node_id),
    shard        SMALLINT NOT NULL DEFAULT 0 CHECK (shard >= 0),
    initial_qty  INTEGER  NOT NULL CHECK (initial_qty >= 0),
    safety_qty   INTEGER  NOT NULL DEFAULT 0 CHECK (safety_qty >= 0),
    reserved     INTEGER  NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold         INTEGER  NOT NULL DEFAULT 0 CHECK (sold >= 0),
    PRIMARY KEY (sku, node_id, shard),
    CONSTRAINT stock_no_oversell       CHECK (reserved + sold <= initial_qty),
    CONSTRAINT stock_respects_safety   CHECK (reserved + sold <= GREATEST(initial_qty - safety_qty, 0))
);

CREATE TABLE IF NOT EXISTS reservations (
    reservation_id UUID PRIMARY KEY,
    status         TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CHECKOUT', 'CONSUMED', 'RELEASED', 'EXPIRED')),
    ship_to_lat    DOUBLE PRECISION NOT NULL,
    ship_to_lon    DOUBLE PRECISION NOT NULL,
    request_lines  JSONB NOT NULL,          -- what the shopper asked for
    allocation     JSONB NOT NULL,          -- chosen plan + explanation ("why this node")
    order_id       UUID,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL,
    closed_at      TIMESTAMPTZ
);
-- The expiry sweeper only ever scans ACTIVE holds, ordered by expiry.
CREATE INDEX IF NOT EXISTS reservations_active_expiry
    ON reservations (expires_at) WHERE status = 'ACTIVE';

-- Exactly which shard rows a hold took units from, so release is exact.
CREATE TABLE IF NOT EXISTS reservation_lines (
    reservation_id UUID     NOT NULL REFERENCES reservations(reservation_id),
    sku            TEXT     NOT NULL,
    node_id        TEXT     NOT NULL,
    shard          SMALLINT NOT NULL,
    qty            INTEGER  NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku, node_id, shard),
    FOREIGN KEY (sku, node_id, shard) REFERENCES stock(sku, node_id, shard)
);

-- The checkout saga. Its row IS the persisted saga state: any replica can
-- resume it. lease_owner/lease_until fence concurrent drivers.
CREATE TABLE IF NOT EXISTS orders (
    order_id           UUID PRIMARY KEY,
    reservation_id     UUID NOT NULL UNIQUE REFERENCES reservations(reservation_id),
    status             TEXT NOT NULL CHECK (status IN (
                           'PENDING_PAYMENT', 'PAYMENT_UNKNOWN', 'PAID',
                           'CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED',
                           'ALLOCATION_FAILED', 'REFUNDED')),
    amount_minor       BIGINT NOT NULL CHECK (amount_minor >= 0),
    payment_token      TEXT NOT NULL,
    payment_started_at TIMESTAMPTZ,
    payment_attempts   INTEGER NOT NULL DEFAULT 0,
    lease_owner        TEXT,
    lease_until        TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error         TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- The saga worker scans only non-terminal orders whose lease has lapsed.
CREATE INDEX IF NOT EXISTS orders_open_by_lease
    ON orders (lease_until)
    WHERE status IN ('PENDING_PAYMENT', 'PAYMENT_UNKNOWN', 'PAID', 'ALLOCATION_FAILED');

CREATE TABLE IF NOT EXISTS shipments (
    order_id    UUID    NOT NULL REFERENCES orders(order_id),
    node_id     TEXT    NOT NULL REFERENCES nodes(node_id),
    sku         TEXT    NOT NULL,
    qty         INTEGER NOT NULL CHECK (qty > 0),
    distance_m  INTEGER NOT NULL CHECK (distance_m >= 0),
    PRIMARY KEY (order_id, node_id, sku)
);

-- Append-only audit trail of every saga transition (who, when, why).
CREATE TABLE IF NOT EXISTS saga_log (
    id          BIGSERIAL PRIMARY KEY,
    order_id    UUID NOT NULL,
    from_status TEXT,
    to_status   TEXT NOT NULL,
    actor       TEXT NOT NULL,
    detail      JSONB,
    at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS saga_log_order ON saga_log (order_id, id);

-- Idempotency: one row per (endpoint scope, client key).
-- IN_PROGRESS rows carry a lease; a replay on another replica waits for the
-- result, or takes over if the owner died (lease expired).
CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope         TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    lease_token   TEXT,
    lease_until   TIMESTAMPTZ,
    response_code INTEGER,
    response_body TEXT,            -- exact bytes returned, so replays are byte-identical
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at  TIMESTAMPTZ,
    PRIMARY KEY (scope, idem_key)
);
CREATE INDEX IF NOT EXISTS idempotency_keys_created ON idempotency_keys (created_at);

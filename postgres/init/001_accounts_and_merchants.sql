-- Source-of-truth tables for the account/merchant "service" that Debezium
-- watches. The cashout pipeline itself never writes here -- these rows
-- change the way a real account-management system would (support freezes an
-- account, a risk model re-scores a merchant, etc.), and Debezium ships
-- those changes into Kafka as CDC events for Flink to react to.
CREATE TABLE accounts
(
    account_id   UUID PRIMARY KEY,
    user_id      UUID         NOT NULL,
    status       VARCHAR(20)  NOT NULL DEFAULT 'active',  -- active | frozen | closed
    risk_tier    VARCHAR(10)  NOT NULL DEFAULT 'low',     -- low | medium | high
    kyc_verified BOOLEAN      NOT NULL DEFAULT true,
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE merchants
(
    merchant_id UUID PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    category    VARCHAR(50),
    risk_tier   VARCHAR(10)  NOT NULL DEFAULT 'low',
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- 500 synthetic accounts, ~8% pre-seeded frozen and ~12% high-risk so the
-- fraud job has something to catch immediately on startup (via Debezium's
-- initial snapshot) without waiting for a live update.
INSERT INTO accounts (account_id, user_id, status, risk_tier, kyc_verified)
SELECT
    gen_random_uuid(),
    gen_random_uuid(),
    CASE WHEN random() < 0.08 THEN 'frozen' ELSE 'active' END,
    CASE WHEN random() < 0.12 THEN 'high' WHEN random() < 0.30 THEN 'medium' ELSE 'low' END,
    random() > 0.02
FROM generate_series(1, 500);

INSERT INTO merchants (merchant_id, name, category, risk_tier)
SELECT
    gen_random_uuid(),
    'merchant-' || g,
    (ARRAY['retail', 'money_service', 'gaming', 'travel', 'crypto_exchange'])[1 + floor(random() * 5)],
    CASE WHEN random() < 0.05 THEN 'high' WHEN random() < 0.20 THEN 'medium' ELSE 'low' END
FROM generate_series(1, 100) AS g;

-- Debezium's Postgres connector (plugin.name=pgoutput) requires the source
-- tables to be part of a publication. publication.autocreate.mode=filtered
-- (set on the connector) creates this automatically from table.include.list,
-- but creating it explicitly here avoids relying on that at connector-start
-- race time.
CREATE PUBLICATION debezium_publication FOR TABLE accounts, merchants;

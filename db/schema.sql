-- refuel platform schema. Applied by the `migrate` job on every deploy; every statement is idempotent.

CREATE TABLE IF NOT EXISTS operators (
    id          text PRIMARY KEY,
    name        text NOT NULL,
    payout_iban text NOT NULL
);

CREATE TABLE IF NOT EXISTS stations (
    id                      text PRIMARY KEY,
    operator_id             text NOT NULL REFERENCES operators(id),
    name                    text NOT NULL,
    currency                text NOT NULL,
    tariff_minor_per_kg     integer NOT NULL,          -- list price per kg of H2
    peak_surcharge_pct      numeric(5,2) NOT NULL DEFAULT 0,
    timezone                text NOT NULL DEFAULT 'Europe/Berlin'
);

-- Fleet customers buy hydrogen at a contracted rate, up to a monthly allowance.
CREATE TABLE IF NOT EXISTS fleet_contracts (
    account_id              text PRIMARY KEY,
    name                    text NOT NULL,
    currency                text NOT NULL,
    contract_minor_per_kg   integer NOT NULL,
    kg_allowance_month      numeric(10,3) NOT NULL,
    kg_used_month           numeric(10,3) NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sessions (
    id                uuid PRIMARY KEY,
    station_id        text NOT NULL REFERENCES stations(id),
    vehicle_id        text NOT NULL,
    account_id        text REFERENCES fleet_contracts(account_id),
    status            text NOT NULL,                   -- active | completed | failed | aborted
    kg_dispensed      numeric(10,3) NOT NULL DEFAULT 0,
    amount_minor      integer,
    currency          text NOT NULL,
    authorization_id  text,
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz
);
CREATE INDEX IF NOT EXISTS sessions_station_started ON sessions (station_id, started_at);

CREATE TABLE IF NOT EXISTS payments (
    id               bigserial PRIMARY KEY,
    session_id       uuid NOT NULL REFERENCES sessions(id),
    kind             text NOT NULL,                    -- authorization | capture | refund
    provider_ref     text,
    amount_minor     integer NOT NULL,
    currency         text NOT NULL,
    status           text NOT NULL,                    -- succeeded | failed
    error            text,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS payments_session ON payments (session_id);

-- Transactional outbox: written in the same transaction as the change it describes.
CREATE TABLE IF NOT EXISTS outbox (
    id            bigserial PRIMARY KEY,
    event_id      uuid NOT NULL UNIQUE,
    aggregate_id  text NOT NULL,
    event_type    text NOT NULL,
    payload       jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz,
    claimed_by    text,
    claimed_until timestamptz
);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS claimed_by text;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS claimed_until timestamptz;
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_claimable ON outbox (claimed_until) WHERE published_at IS NULL;

-- Double-entry ledger: every txn_id has debits equal to credits.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id            bigserial PRIMARY KEY,
    txn_id        uuid NOT NULL,
    account       text NOT NULL,                       -- e.g. customer:card, operator:<id>:payable, platform:fees
    direction     text NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor  integer NOT NULL CHECK (amount_minor >= 0),
    currency      text NOT NULL,
    session_id    uuid,
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_txn ON ledger_entries (txn_id);

-- Settlement consumes each event at most once.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      uuid PRIMARY KEY,
    processed_at  timestamptz NOT NULL DEFAULT now()
);

INSERT INTO operators (id, name, payout_iban) VALUES
    ('op-nordwind', 'Nordwind Energie GmbH', 'DE44500105175407324931'),
    ('op-alpenh2',  'AlpenH2 AG',            'DE89370400440532013000')
ON CONFLICT DO NOTHING;

INSERT INTO stations (id, operator_id, name, currency, tariff_minor_per_kg, peak_surcharge_pct) VALUES
    ('st-hamburg-hafen',  'op-nordwind', 'Hamburg Hafen',      'EUR', 1390, 8.00),
    ('st-berlin-west',    'op-nordwind', 'Berlin Westkreuz',   'EUR', 1420, 10.00),
    ('st-muenchen-nord',  'op-alpenh2',  'München Nord',       'EUR', 1450, 12.50),
    ('st-stuttgart-a8',   'op-alpenh2',  'Stuttgart A8',       'EUR', 1435, 12.50)
ON CONFLICT DO NOTHING;

INSERT INTO fleet_contracts (account_id, name, currency, contract_minor_per_kg, kg_allowance_month) VALUES
    ('fleet-hanse-taxi',   'Hanse Taxi eG',          'EUR', 1180, 40000),
    ('fleet-bavaria-bus',  'Bavaria Regionalbus',    'EUR', 1125, 120000),
    ('fleet-kurier24',     'Kurier24 Logistik',      'EUR', 1210, 15000)
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS account (
    id bigint PRIMARY KEY CHECK (id > 0),
    balance bigint NOT NULL CHECK (balance >= 0)
);
CREATE TABLE IF NOT EXISTS transfer (
    id uuid PRIMARY KEY,
    request_key varchar(80) NOT NULL UNIQUE,
    sender bigint NOT NULL REFERENCES account,
    recipient bigint NOT NULL REFERENCES account,
    amount bigint NOT NULL CHECK (amount > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (sender <> recipient)
);
CREATE TABLE IF NOT EXISTS outbox (
    event_id uuid PRIMARY KEY REFERENCES transfer,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS pending_events ON outbox (created_at, event_id)
    WHERE published_at IS NULL;

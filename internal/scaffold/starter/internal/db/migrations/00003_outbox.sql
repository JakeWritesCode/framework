-- +goose Up
CREATE TYPE outbox_status AS ENUM ('pending', 'local_only', 'sent', 'failed');

CREATE TABLE outbox_events (
    id uuid PRIMARY KEY,
    type text NOT NULL,
    payload jsonb NOT NULL,
    correlation_id text NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    status outbox_status NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_owner text,
    lease_expires_at timestamptz,
    last_error text,
    sent_at timestamptz,
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT outbox_events_type_not_empty CHECK (type <> '')
);

CREATE INDEX outbox_events_pending_idx
    ON outbox_events (available_at, occurred_at)
    WHERE status = 'pending';

CREATE INDEX outbox_events_local_expiry_idx
    ON outbox_events (expires_at)
    WHERE status = 'local_only';

-- +goose Down
DROP TABLE outbox_events;
DROP TYPE outbox_status;

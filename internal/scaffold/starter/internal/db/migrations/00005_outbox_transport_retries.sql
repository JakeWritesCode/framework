-- +goose Up
ALTER TABLE outbox_events
    ADD COLUMN transport_attempts integer NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE outbox_events
    DROP COLUMN transport_attempts;

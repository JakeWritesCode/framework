-- +goose Up
CREATE TABLE progress (
    user_id uuid PRIMARY KEY,
    completed integer NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT progress_completed_nonnegative CHECK (completed >= 0)
);

-- +goose Down
DROP TABLE progress;

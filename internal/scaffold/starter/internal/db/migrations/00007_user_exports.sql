-- +goose Up
CREATE TYPE user_export_status AS ENUM ('pending', 'ready');

CREATE TABLE user_exports (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES profiles (id) ON DELETE CASCADE,
    status user_export_status NOT NULL DEFAULT 'pending',
    display_name text,
    requested_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    expires_at timestamptz NOT NULL,
    CONSTRAINT user_exports_display_name_length CHECK (display_name IS NULL OR char_length(display_name) <= 200)
);

CREATE INDEX user_exports_user_id_idx ON user_exports (user_id);
CREATE INDEX user_exports_expires_at_idx ON user_exports (expires_at);

-- +goose Down
DROP TABLE user_exports;
DROP TYPE user_export_status;

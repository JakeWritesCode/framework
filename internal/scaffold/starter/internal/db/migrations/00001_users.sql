-- +goose Up
CREATE TABLE profiles (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    display_name text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT profiles_display_name_length CHECK (char_length(display_name) <= 200)
);

CREATE TABLE identity_bindings (
    issuer text NOT NULL,
    subject text NOT NULL,
    user_id uuid REFERENCES profiles (id) ON DELETE SET NULL,
    session_version bigint NOT NULL DEFAULT 0,
    blocked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT identity_bindings_issuer_subject_key UNIQUE (issuer, subject),
    CONSTRAINT identity_bindings_issuer_not_empty CHECK (issuer <> ''),
    CONSTRAINT identity_bindings_subject_not_empty CHECK (subject <> '')
);

CREATE UNIQUE INDEX identity_bindings_user_id_key
    ON identity_bindings (user_id)
    WHERE user_id IS NOT NULL;

-- +goose Down
DROP TABLE identity_bindings;
DROP TABLE profiles;

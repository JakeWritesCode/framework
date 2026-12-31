-- +goose Up
ALTER TYPE user_export_status ADD VALUE IF NOT EXISTS 'failed';

-- +goose Down
-- PostgreSQL cannot remove an enum value safely; failed stays valid.
SELECT 1;

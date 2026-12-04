-- Run ONCE against your existing legacy Immich PostgreSQL database as superuser (`postgres`):
--   psql -U postgres -d immich -f deploy/overlay/postgres/create-ro-user.sql
--
-- Creates a strictly READ-ONLY role for immich-rs Strangler-Fig mirroring.
-- `immich-rs` also enforces `SET default_transaction_read_only = on` on every legacy connection.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'immich_rs_ro') THEN
        CREATE ROLE immich_rs_ro LOGIN PASSWORD 'replace_with_strong_ro_password';
    END IF;
END
$$;

ALTER ROLE immich_rs_ro SET default_transaction_read_only = on;
ALTER ROLE immich_rs_ro SET statement_timeout = '15000ms';

GRANT CONNECT ON DATABASE immich TO immich_rs_ro;
GRANT USAGE ON SCHEMA public TO immich_rs_ro;
GRANT SELECT ON TABLE
    "user",
    "session",
    "api_key",
    "asset",
    "asset_exif",
    "asset_file",
    "album",
    "album_asset",
    "album_user",
    "library"
TO immich_rs_ro;

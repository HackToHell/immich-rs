-- Migration 1: PostgreSQL 17+ extensions, immutable index wrappers, identity, auth, and user groups

CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS cube;
CREATE EXTENSION IF NOT EXISTS earthdistance;

-- Schema-qualified IMMUTABLE wrappers so expression indexes survive pg_dump/pg_restore empty search_path
CREATE OR REPLACE FUNCTION public.f_unaccent(text)
RETURNS text
LANGUAGE sql
IMMUTABLE PARALLEL SAFE STRICT
AS $$
    SELECT public.unaccent('public.unaccent', $1);
$$;

CREATE OR REPLACE FUNCTION public.ll_to_earth_public(double precision, double precision)
RETURNS public.earth
LANGUAGE sql
IMMUTABLE PARALLEL SAFE STRICT
AS $$
    SELECT public.cube(
        public.cube(
            public.cube(public.earth() * cos(radians($1)) * cos(radians($2))),
            public.earth() * cos(radians($1)) * sin(radians($2))
        ),
        public.earth() * sin(radians($1))
    )::public.earth;
$$;

-- RFC 9562 UUIDv7 generator in SQL for monotonic update_id and create_id columns
CREATE OR REPLACE FUNCTION public.immich_uuid_v7(p_timestamp timestamptz DEFAULT clock_timestamp())
RETURNS uuid
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    unix_ts_ms bigint;
    uuid_bytes bytea;
BEGIN
    unix_ts_ms := floor(extract(epoch FROM p_timestamp) * 1000)::bigint;
    uuid_bytes := public.gen_random_bytes(16);
    uuid_bytes := set_byte(uuid_bytes, 0, ((unix_ts_ms >> 40) & 255)::int);
    uuid_bytes := set_byte(uuid_bytes, 1, ((unix_ts_ms >> 32) & 255)::int);
    uuid_bytes := set_byte(uuid_bytes, 2, ((unix_ts_ms >> 24) & 255)::int);
    uuid_bytes := set_byte(uuid_bytes, 3, ((unix_ts_ms >> 16) & 255)::int);
    uuid_bytes := set_byte(uuid_bytes, 4, ((unix_ts_ms >> 8) & 255)::int);
    uuid_bytes := set_byte(uuid_bytes, 5, (unix_ts_ms & 255)::int);
    -- Version 7
    uuid_bytes := set_byte(uuid_bytes, 6, (get_byte(uuid_bytes, 6) & 15) | 112);
    -- Variant RFC 4122
    uuid_bytes := set_byte(uuid_bytes, 8, (get_byte(uuid_bytes, 8) & 63) | 128);
    RETURN encode(uuid_bytes, 'hex')::uuid;
END;
$$;

-- Standard updated_at + monotonic update_id trigger
CREATE OR REPLACE FUNCTION public.set_updated_at_and_id()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    NEW.update_id := public.immich_uuid_v7(NEW.updated_at);
    RETURN NEW;
END;
$$;

-- Cluster groups (cross-user facial recognition boundary)
CREATE TABLE cluster_groups (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    name TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_cluster_groups_update_id ON cluster_groups (update_id);
CREATE TRIGGER trg_cluster_groups_updated BEFORE UPDATE ON cluster_groups
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Users
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NULL,
    pin_code_hash TEXT NULL,
    name TEXT NOT NULL DEFAULT '',
    is_admin BOOLEAN NOT NULL DEFAULT false,
    should_change_password BOOLEAN NOT NULL DEFAULT true,
    avatar_color TEXT NULL CHECK (avatar_color IS NULL OR avatar_color IN ('primary','pink','red','yellow','blue','green','purple','orange','gray','amber')),
    profile_image_path TEXT NOT NULL DEFAULT '',
    profile_changed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    oauth_id TEXT NULL,
    storage_label TEXT NULL UNIQUE,
    quota_size_in_bytes BIGINT NULL CHECK (quota_size_in_bytes IS NULL OR quota_size_in_bytes >= 0),
    quota_usage_in_bytes BIGINT NOT NULL DEFAULT 0 CHECK (quota_usage_in_bytes >= 0),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','removing','deleted')),
    cluster_group_id UUID NOT NULL REFERENCES cluster_groups(id) ON UPDATE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_users_id_cluster_group UNIQUE (id, cluster_group_id)
);

CREATE INDEX idx_users_update_id ON users (update_id);
CREATE INDEX idx_users_cluster_group_id ON users (cluster_group_id);
CREATE INDEX idx_users_updated_at_id ON users (updated_at, id);
CREATE INDEX idx_users_oauth_id ON users (oauth_id) WHERE oauth_id IS NOT NULL;
CREATE TRIGGER trg_users_updated BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- User metadata (preferences, onboarding, license)
CREATE TABLE user_metadata (
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    key TEXT NOT NULL CHECK (key IN ('preferences','license','onboarding')),
    value JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (user_id, key)
);

CREATE INDEX idx_user_metadata_update_id ON user_metadata (update_id);
CREATE TRIGGER trg_user_metadata_updated BEFORE UPDATE ON user_metadata
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Sessions
CREATE TABLE sessions (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    parent_id UUID NULL REFERENCES sessions(id) ON UPDATE CASCADE ON DELETE CASCADE,
    token_hash BYTEA NOT NULL UNIQUE,
    device_type TEXT NOT NULL DEFAULT '',
    device_os TEXT NOT NULL DEFAULT '',
    app_version TEXT NULL,
    expires_at TIMESTAMPTZ NULL,
    pin_expires_at TIMESTAMPTZ NULL,
    oauth_sid TEXT NULL,
    oauth_bearer_token TEXT NULL,
    is_pending_sync_reset BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_sessions_user_id ON sessions (user_id);
CREATE INDEX idx_sessions_oauth_sid ON sessions (oauth_sid) WHERE oauth_sid IS NOT NULL;
CREATE INDEX idx_sessions_update_id ON sessions (update_id);
CREATE TRIGGER trg_sessions_updated BEFORE UPDATE ON sessions
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- API Keys (172 upstream + v2027 granular permissions)
CREATE TABLE api_keys (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NOT NULL,
    key_hash BYTEA NOT NULL UNIQUE,
    permissions TEXT[] NOT NULL DEFAULT '{}'::text[],
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_api_keys_user_id ON api_keys (user_id);
CREATE INDEX idx_api_keys_update_id ON api_keys (update_id);
CREATE TRIGGER trg_api_keys_updated BEFORE UPDATE ON api_keys
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Passkeys (WebAuthn)
CREATE TABLE passkeys (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NULL,
    credential_id TEXT NOT NULL UNIQUE,
    public_key BYTEA NOT NULL,
    counter BIGINT NOT NULL DEFAULT 0,
    transports TEXT[] NOT NULL DEFAULT '{}'::text[],
    backed_up BOOLEAN NOT NULL DEFAULT false,
    device_type TEXT NOT NULL DEFAULT 'singleDevice',
    used_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_passkeys_user_id ON passkeys (user_id);
CREATE INDEX idx_passkeys_update_id ON passkeys (update_id);
CREATE TRIGGER trg_passkeys_updated BEFORE UPDATE ON passkeys
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Auth Challenges (WebAuthn registration/auth + OAuth/AppLogin PKCE)
CREATE TABLE auth_challenges (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    type TEXT NOT NULL CHECK (type IN ('PasskeyRegistration','PasskeyAuthentication','AppLogin')),
    challenge TEXT NOT NULL UNIQUE,
    user_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    code_challenge TEXT NULL,
    payload JSONB NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_auth_challenges_expires_at ON auth_challenges (expires_at);

-- Flat (non-nested) User Groups (2027 Roadmap)
-- Ownership lives exclusively on user_groups.owner_id; only the owner can mutate membership.
CREATE TABLE user_groups (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    avatar_color TEXT NULL CHECK (avatar_color IS NULL OR avatar_color IN ('primary','pink','red','yellow','blue','green','purple','orange','gray','amber')),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_user_groups_owner_id ON user_groups (owner_id);
CREATE INDEX idx_user_groups_update_id ON user_groups (update_id);
CREATE TRIGGER trg_user_groups_updated BEFORE UPDATE ON user_groups
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE user_group_members (
    group_id UUID NOT NULL REFERENCES user_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    role TEXT NOT NULL DEFAULT 'member' CHECK (role IN ('member','admin')),
    create_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    joined_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (group_id, user_id)
);

CREATE INDEX idx_user_group_members_user_id ON user_group_members (user_id, group_id);
CREATE INDEX idx_user_group_members_create_id ON user_group_members (create_id);
CREATE INDEX idx_user_group_members_update_id ON user_group_members (update_id);
CREATE TRIGGER trg_user_group_members_updated BEFORE UPDATE ON user_group_members
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Cluster group join requests
CREATE TABLE cluster_group_requests (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    cluster_group_id UUID NOT NULL REFERENCES cluster_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    invited_by_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_cluster_group_requests UNIQUE (cluster_group_id, user_id)
);

CREATE INDEX idx_cluster_group_requests_user_id ON cluster_group_requests (user_id);

-- Migration 2: Libraries, Stacks, Assets, EXIF, Files, A/V, Edits, Resumable Uploads (RUFH+TUS), Auto-Stack, Move History

CREATE TABLE libraries (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NOT NULL,
    import_paths TEXT[] NOT NULL DEFAULT '{}'::text[],
    exclusion_patterns TEXT[] NOT NULL DEFAULT '{}'::text[],
    is_read_only BOOLEAN NOT NULL DEFAULT false,
    watch_enabled BOOLEAN NOT NULL DEFAULT true,
    refreshed_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_libraries_owner_id ON libraries (owner_id);
CREATE INDEX idx_libraries_update_id ON libraries (update_id);
CREATE TRIGGER trg_libraries_updated BEFORE UPDATE ON libraries
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE stacks (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    primary_asset_id UUID NOT NULL UNIQUE,
    auto_stacked BOOLEAN NOT NULL DEFAULT false,
    stack_reason TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_stacks_owner_id ON stacks (owner_id);
CREATE INDEX idx_stacks_update_id ON stacks (update_id);
CREATE TRIGGER trg_stacks_updated BEFORE UPDATE ON stacks
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE assets (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    library_id UUID NULL REFERENCES libraries(id) ON UPDATE CASCADE ON DELETE CASCADE,
    stack_id UUID NULL REFERENCES stacks(id) ON UPDATE CASCADE ON DELETE SET NULL,
    duplicate_id UUID NULL,
    live_photo_video_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE SET NULL,
    type TEXT NOT NULL CHECK (type IN ('IMAGE','VIDEO','AUDIO','OTHER')),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('partial','active','trashed','deleted')),
    visibility TEXT NOT NULL DEFAULT 'timeline' CHECK (visibility IN ('timeline','archive','hidden','locked')),
    original_path TEXT NOT NULL,
    original_file_name TEXT NOT NULL,
    storage_backend TEXT NOT NULL DEFAULT 'local',
    device_asset_id TEXT NOT NULL DEFAULT '',
    device_id TEXT NOT NULL DEFAULT '',
    checksum_sha1 BYTEA NOT NULL,
    checksum_sha256 BYTEA NULL,
    checksum_algorithm TEXT NOT NULL DEFAULT 'sha1' CHECK (checksum_algorithm IN ('sha1','sha1-path')),
    file_size_in_bytes BIGINT NOT NULL DEFAULT 0 CHECK (file_size_in_bytes >= 0),
    width INTEGER NULL,
    height INTEGER NULL,
    duration_ms INTEGER NULL,
    is_favorite BOOLEAN NOT NULL DEFAULT false,
    is_offline BOOLEAN NOT NULL DEFAULT false,
    is_external BOOLEAN NOT NULL DEFAULT false,
    is_edited BOOLEAN NOT NULL DEFAULT false,
    thumbhash BYTEA NULL,
    phash BIGINT NULL,
    file_created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    file_modified_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    local_date_time TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_assets_id_stack UNIQUE (id, stack_id)
);

-- Enforce that stacks.primary_asset_id always belongs to that stack (DEFERRABLE for atomic creation)
ALTER TABLE stacks
    ADD CONSTRAINT fk_stacks_primary_member
    FOREIGN KEY (primary_asset_id, id)
    REFERENCES assets(id, stack_id)
    ON UPDATE CASCADE ON DELETE CASCADE
    DEFERRABLE INITIALLY DEFERRED;

-- Per-user / per-library SHA-1 dedup uniqueness (covers active/trashed/partial uploads)
CREATE UNIQUE INDEX uq_assets_owner_checksum_no_lib
    ON assets (owner_id, checksum_sha1)
    WHERE library_id IS NULL AND status != 'deleted';

CREATE UNIQUE INDEX uq_assets_owner_lib_checksum
    ON assets (owner_id, library_id, checksum_sha1)
    WHERE library_id IS NOT NULL AND status != 'deleted';

CREATE INDEX idx_assets_owner_timeline
    ON assets (owner_id, local_date_time DESC, id DESC)
    WHERE visibility = 'timeline' AND status = 'active' AND deleted_at IS NULL;

CREATE INDEX idx_assets_local_date
    ON assets (((local_date_time AT TIME ZONE 'UTC')::date));

CREATE INDEX idx_assets_local_month
    ON assets ((date_trunc('MONTH', local_date_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'));

CREATE INDEX idx_assets_owner_update_id ON assets (owner_id, update_id);
CREATE INDEX idx_assets_update_id ON assets (update_id);
CREATE INDEX idx_assets_stack_id ON assets (stack_id) WHERE stack_id IS NOT NULL;
CREATE INDEX idx_assets_duplicate_id ON assets (duplicate_id) WHERE duplicate_id IS NOT NULL;
CREATE INDEX idx_assets_library_path ON assets (library_id, original_path) WHERE library_id IS NOT NULL;
CREATE INDEX idx_assets_owner_phash ON assets (owner_id, phash) WHERE phash IS NOT NULL;
CREATE INDEX idx_assets_partial_cleanup ON assets (created_at) WHERE status = 'partial';
CREATE INDEX idx_assets_filename_trgm ON assets USING gin (public.f_unaccent(original_file_name) gin_trgm_ops);

CREATE TRIGGER trg_assets_updated BEFORE UPDATE ON assets
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Remember manual unstacks so auto-stacking does not re-stack rejected pairs
CREATE TABLE stack_rejected_pairs (
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_a_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_b_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (asset_a_id < asset_b_id),
    PRIMARY KEY (owner_id, asset_a_id, asset_b_id)
);

-- EXIF metadata (city/state/country are geocoder projections respecting locked_properties)
CREATE TABLE asset_exif (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    make TEXT NULL,
    model TEXT NULL,
    lens_model TEXT NULL,
    exif_image_width INTEGER NULL,
    exif_image_height INTEGER NULL,
    file_size_in_bytes BIGINT NULL,
    orientation TEXT NULL,
    date_time_original TIMESTAMPTZ NULL,
    modify_date TIMESTAMPTZ NULL,
    f_number DOUBLE PRECISION NULL,
    focal_length DOUBLE PRECISION NULL,
    iso INTEGER NULL,
    exposure_time TEXT NULL,
    fps DOUBLE PRECISION NULL,
    latitude DOUBLE PRECISION NULL,
    longitude DOUBLE PRECISION NULL,
    altitude DOUBLE PRECISION NULL,
    city TEXT NULL,
    state TEXT NULL,
    country TEXT NULL,
    description TEXT NOT NULL DEFAULT '',
    live_photo_cid TEXT NULL,
    auto_stack_id TEXT NULL,
    time_zone TEXT NULL,
    projection_type TEXT NULL,
    profile_description TEXT NULL,
    colorspace TEXT NULL,
    bits_per_sample INTEGER NULL,
    rating SMALLINT NULL CHECK (rating IS NULL OR (rating >= 1 AND rating <= 5)),
    tags TEXT[] NULL,
    locked_properties TEXT[] NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_asset_exif_earth ON asset_exif USING gist (public.ll_to_earth_public(latitude, longitude))
    WHERE latitude IS NOT NULL AND longitude IS NOT NULL;
CREATE INDEX idx_asset_exif_city ON asset_exif (city) WHERE city IS NOT NULL;
CREATE INDEX idx_asset_exif_live_cid ON asset_exif (live_photo_cid) WHERE live_photo_cid IS NOT NULL;
CREATE INDEX idx_asset_exif_auto_stack ON asset_exif (auto_stack_id) WHERE auto_stack_id IS NOT NULL;
CREATE INDEX idx_asset_exif_description_trgm ON asset_exif USING gin (public.f_unaccent(description) gin_trgm_ops);
CREATE INDEX idx_asset_exif_update_id ON asset_exif (update_id);
CREATE TRIGGER trg_asset_exif_updated BEFORE UPDATE ON asset_exif
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Derived files (thumbnails, previews, fullsize, sidecars, encoded videos)
CREATE TABLE asset_files (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    type TEXT NOT NULL CHECK (type IN ('fullsize','preview','thumbnail','sidecar','encoded_video')),
    path TEXT NOT NULL,
    is_edited BOOLEAN NOT NULL DEFAULT false,
    is_progressive BOOLEAN NOT NULL DEFAULT false,
    is_transparent BOOLEAN NOT NULL DEFAULT false,
    file_size_in_bytes BIGINT NOT NULL DEFAULT 0,
    checksum_sha256 BYTEA NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_asset_files_type_edited UNIQUE (asset_id, type, is_edited)
);

CREATE INDEX idx_asset_files_update_id ON asset_files (update_id);
CREATE TRIGGER trg_asset_files_updated BEFORE UPDATE ON asset_files
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Audio, Video & Keyframe metadata (H.273 color + Dolby Vision)
CREATE TABLE asset_audio (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    bitrate INTEGER NOT NULL,
    stream_index SMALLINT NOT NULL,
    profile SMALLINT NULL,
    codec_name TEXT NOT NULL
);

CREATE TABLE asset_video (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    bitrate INTEGER NOT NULL,
    frame_count INTEGER NOT NULL,
    time_base INTEGER NOT NULL,
    stream_index SMALLINT NOT NULL,
    profile SMALLINT NULL,
    level SMALLINT NULL,
    color_primaries SMALLINT NOT NULL DEFAULT 2,
    color_transfer SMALLINT NOT NULL DEFAULT 2,
    color_matrix SMALLINT NOT NULL DEFAULT 2,
    dv_profile SMALLINT NULL,
    dv_level SMALLINT NULL,
    dv_bl_signal_compatibility_id SMALLINT NULL,
    codec_name TEXT NOT NULL,
    format_name TEXT NOT NULL,
    format_long_name TEXT NOT NULL,
    pixel_format TEXT NOT NULL,
    is_fragmented BOOLEAN NOT NULL DEFAULT false
);

CREATE TABLE asset_keyframes (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    pts INTEGER[] NOT NULL,
    acc_duration INTEGER[] NOT NULL,
    own_duration INTEGER[] NOT NULL,
    total_duration INTEGER NOT NULL,
    packet_count INTEGER NOT NULL,
    output_frames INTEGER NOT NULL
);

-- Non-destructive edit stack
CREATE TABLE asset_edits (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('crop','rotate','mirror','adjust')),
    parameters JSONB NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_asset_edits_sequence UNIQUE (asset_id, sequence)
);

CREATE INDEX idx_asset_edits_update_id ON asset_edits (update_id);
CREATE TRIGGER trg_asset_edits_updated BEFORE UPDATE ON asset_edits
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Asset key-value metadata
CREATE TABLE asset_metadata (
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    key TEXT NOT NULL,
    value JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (asset_id, key)
);

CREATE INDEX idx_asset_metadata_update_id ON asset_metadata (update_id);
CREATE TRIGGER trg_asset_metadata_updated BEFORE UPDATE ON asset_metadata
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Resumable chunked uploads (IETF RUFH primary + optional TUS compatibility)
-- Ties directly to a hidden partial asset + reserves user quota up front
CREATE TABLE upload_sessions (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL UNIQUE REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    shared_link_id UUID NULL,
    protocol TEXT NOT NULL DEFAULT 'rufh' CHECK (protocol IN ('rufh','tus')),
    original_file_name TEXT NOT NULL,
    mime_type TEXT NULL,
    upload_length BIGINT NOT NULL CHECK (upload_length > 0),
    upload_offset BIGINT NOT NULL DEFAULT 0 CHECK (upload_offset >= 0 AND upload_offset <= upload_length),
    reserved_quota_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reserved_quota_bytes >= 0),
    expected_repr_digest TEXT NULL,
    storage_key TEXT NOT NULL,
    s3_multipart_id TEXT NULL,
    metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','completing','completed','aborted','expired')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_upload_sessions_user_status ON upload_sessions (user_id, status);
CREATE INDEX idx_upload_sessions_expires_at ON upload_sessions (expires_at) WHERE status = 'open';
CREATE INDEX idx_upload_sessions_shared_link ON upload_sessions (shared_link_id) WHERE shared_link_id IS NOT NULL AND status = 'open';

CREATE TABLE upload_chunks (
    session_id UUID NOT NULL REFERENCES upload_sessions(id) ON UPDATE CASCADE ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    byte_length INTEGER NOT NULL CHECK (byte_length > 0),
    sha256 BYTEA NOT NULL,
    etag TEXT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (session_id, chunk_index)
);

-- Automatic stacking rules (2027 Roadmap)
CREATE TABLE auto_stack_rules (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    burst_window_ms INTEGER NOT NULL DEFAULT 3000 CHECK (burst_window_ms BETWEEN 100 AND 30000),
    max_total_span_ms INTEGER NOT NULL DEFAULT 15000 CHECK (max_total_span_ms BETWEEN 1000 AND 120000),
    max_phash_distance SMALLINT NOT NULL DEFAULT 10 CHECK (max_phash_distance BETWEEN 0 AND 32),
    min_clip_similarity REAL NOT NULL DEFAULT 0.92 CHECK (min_clip_similarity BETWEEN 0.5 AND 1.0),
    stack_mobile_edits BOOLEAN NOT NULL DEFAULT true,
    stack_raw_jpeg BOOLEAN NOT NULL DEFAULT true,
    primary_selection TEXT NOT NULL DEFAULT 'best_quality' CHECK (primary_selection IN ('best_quality','edited_first','raw_first','earliest')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_auto_stack_rules_owner ON auto_stack_rules (owner_id);

-- Crash-safe storage template migration log
CREATE TABLE move_history (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    entity_id UUID NOT NULL,
    path_type TEXT NOT NULL,
    old_path TEXT NOT NULL,
    new_path TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_move_history_entity ON move_history (entity_id, path_type);

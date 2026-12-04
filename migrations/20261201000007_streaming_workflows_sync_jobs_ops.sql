-- Migration 7: Video HLS Sessions, Extism Plugins & Workflows, Commit-Safe Sync Changelog + Triggers, Hardened Job Queue, Ops

-- Principal-bound HLS video streaming sessions
CREATE TABLE video_stream_sessions (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    principal_user_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    shared_link_id UUID NULL REFERENCES shared_links(id) ON UPDATE CASCADE ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT chk_video_session_principal CHECK (num_nonnulls(principal_user_id, shared_link_id) = 1)
);

CREATE INDEX idx_video_stream_sessions_expires ON video_stream_sessions (expires_at);
CREATE INDEX idx_video_stream_sessions_asset ON video_stream_sessions (asset_id);

CREATE TABLE video_stream_variants (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    session_id UUID NOT NULL REFERENCES video_stream_sessions(id) ON UPDATE CASCADE ON DELETE CASCADE,
    bitrate INTEGER NOT NULL,
    codec TEXT NOT NULL CHECK (codec IN ('h264','hevc','av1')),
    resolution SMALLINT NOT NULL CHECK (resolution IN (480,720,1080,1440,2160)),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_video_stream_variant UNIQUE (session_id, bitrate, resolution, codec)
);

CREATE TABLE video_stream_segments (
    variant_id UUID NOT NULL REFERENCES video_stream_variants(id) ON UPDATE CASCADE ON DELETE CASCADE,
    segment_index INTEGER NOT NULL CHECK (segment_index >= 0),
    duration_us INTEGER NOT NULL CHECK (duration_us > 0),
    PRIMARY KEY (variant_id, segment_index)
);

-- Extism WASM Plugins & Workflows
CREATE TABLE plugins (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    enabled BOOLEAN NOT NULL DEFAULT true,
    name TEXT NOT NULL UNIQUE,
    version TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL DEFAULT '',
    wasm_bytes BYTEA NOT NULL,
    templates JSONB NOT NULL DEFAULT '[]'::jsonb,
    sha256_hash BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_plugins_name_version UNIQUE (name, version)
);

CREATE TABLE plugin_methods (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    plugin_id UUID NOT NULL REFERENCES plugins(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    types TEXT[] NOT NULL DEFAULT ARRAY['AssetV1']::text[],
    host_functions BOOLEAN NOT NULL DEFAULT false,
    allowed_hosts TEXT[] NOT NULL DEFAULT '{}'::text[],
    schema JSONB NULL,
    ui_hints TEXT[] NOT NULL DEFAULT '{}'::text[],
    CONSTRAINT uq_plugin_methods UNIQUE (plugin_id, name)
);

CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    trigger TEXT NOT NULL,
    name TEXT NULL,
    description TEXT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    logging BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_workflows_owner_trigger ON workflows (owner_id, trigger) WHERE enabled = true;
CREATE INDEX idx_workflows_update_id ON workflows (update_id);
CREATE TRIGGER trg_workflows_updated BEFORE UPDATE ON workflows
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE workflow_steps (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON UPDATE CASCADE ON DELETE CASCADE,
    plugin_method_id UUID NULL REFERENCES plugin_methods(id) ON UPDATE CASCADE ON DELETE CASCADE,
    builtin_action TEXT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    config JSONB NULL,
    step_order INTEGER NOT NULL CHECK (step_order >= 0),
    CONSTRAINT chk_workflow_step_target CHECK (num_nonnulls(plugin_method_id, builtin_action) = 1)
);

CREATE INDEX idx_workflow_steps_workflow ON workflow_steps (workflow_id, step_order);

CREATE TABLE workflow_logs (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON UPDATE CASCADE ON DELETE CASCADE,
    workflow_step_id UUID NULL REFERENCES workflow_steps(id) ON UPDATE CASCADE ON DELETE SET NULL,
    run_id UUID NOT NULL,
    trigger_data_id UUID NULL,
    result TEXT NOT NULL CHECK (result IN ('completed','halted','error')),
    message TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_workflow_logs_workflow_created ON workflow_logs (workflow_id, created_at DESC);

-- Commit-order-safe Sync v2 Tombstone & Revocation Changelog (keys only, NO stale payload snapshots!)
-- Consumers read strictly WHERE txid < pg_snapshot_xmin(pg_current_snapshot()) ordered by (txid, seq).
CREATE TABLE sync_changelog (
    seq BIGSERIAL PRIMARY KEY,
    txid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    entity_type TEXT NOT NULL,
    entity_id UUID NOT NULL,
    secondary_id UUID NULL,
    extra_key TEXT NULL,
    op TEXT NOT NULL DEFAULT 'delete' CHECK (op IN ('delete','revoke','reset')),
    recipient_user_id UUID NULL,
    owner_id UUID NULL,
    album_id UUID NULL,
    partner_owner_id UUID NULL,
    cluster_group_id UUID NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_sync_changelog_txid_seq ON sync_changelog (txid, seq);
CREATE INDEX idx_sync_changelog_recipient ON sync_changelog (recipient_user_id, txid, seq) WHERE recipient_user_id IS NOT NULL;
CREATE INDEX idx_sync_changelog_owner ON sync_changelog (owner_id, txid, seq) WHERE owner_id IS NOT NULL;
CREATE INDEX idx_sync_changelog_album ON sync_changelog (album_id, txid, seq) WHERE album_id IS NOT NULL;
CREATE INDEX idx_sync_changelog_cluster ON sync_changelog (cluster_group_id, txid, seq) WHERE cluster_group_id IS NOT NULL;
CREATE INDEX idx_sync_changelog_created_at ON sync_changelog (created_at);

-- Statement-level AFTER DELETE triggers with pg_trigger_depth() guards covering all upstream audited relations
CREATE OR REPLACE FUNCTION public.audit_user_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, op)
    SELECT 'UserDeleteV1', id, id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_user_delete AFTER DELETE ON users
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_user_delete();

CREATE OR REPLACE FUNCTION public.audit_user_metadata_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, extra_key, owner_id, op)
    SELECT 'UserMetadataDeleteV1', user_id, key, user_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_user_metadata_delete AFTER DELETE ON user_metadata
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_user_metadata_delete();

CREATE OR REPLACE FUNCTION public.audit_asset_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, op)
    SELECT 'AssetDeleteV1', id, owner_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_asset_delete AFTER DELETE ON assets
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_asset_delete();

CREATE OR REPLACE FUNCTION public.audit_asset_edit_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, owner_id, op)
    SELECT 'AssetEditDeleteV1', o.id, o.asset_id, a.owner_id, 'delete'
    FROM old_rows o LEFT JOIN assets a ON a.id = o.asset_id;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_asset_edit_delete AFTER DELETE ON asset_edits
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_asset_edit_delete();

CREATE OR REPLACE FUNCTION public.audit_asset_metadata_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, extra_key, owner_id, op)
    SELECT 'AssetMetadataDeleteV1', o.asset_id, o.key, a.owner_id, 'delete'
    FROM old_rows o LEFT JOIN assets a ON a.id = o.asset_id;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_asset_metadata_delete AFTER DELETE ON asset_metadata
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_asset_metadata_delete();

CREATE OR REPLACE FUNCTION public.audit_asset_ocr_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, owner_id, op)
    SELECT 'AssetOcrDeleteV1', o.id, o.asset_id, a.owner_id, 'delete'
    FROM old_rows o LEFT JOIN assets a ON a.id = o.asset_id;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_asset_ocr_delete AFTER DELETE ON asset_ocr
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_asset_ocr_delete();

CREATE OR REPLACE FUNCTION public.audit_asset_face_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, owner_id, cluster_group_id, op)
    SELECT 'AssetFaceDeleteV1', id, asset_id, owner_id, cluster_group_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_asset_face_delete AFTER DELETE ON asset_faces
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_asset_face_delete();

CREATE OR REPLACE FUNCTION public.audit_person_group_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, cluster_group_id, op)
    SELECT 'PersonDeleteV1', id, cluster_group_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_person_group_delete AFTER DELETE ON person_groups
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_person_group_delete();

CREATE OR REPLACE FUNCTION public.audit_person_profile_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, cluster_group_id, op)
    SELECT 'PersonDeleteV1', person_group_id, owner_id, cluster_group_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_person_profile_delete AFTER DELETE ON person_profiles
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() <= 1)
    EXECUTE FUNCTION public.audit_person_profile_delete();

CREATE OR REPLACE FUNCTION public.audit_album_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, album_id, op)
    SELECT 'AlbumDeleteV1', id, owner_id, id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_album_delete AFTER DELETE ON albums
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_album_delete();

CREATE OR REPLACE FUNCTION public.audit_album_asset_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, album_id, op)
    SELECT 'AlbumToAssetDeleteV1', album_id, asset_id, album_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_album_asset_delete AFTER DELETE ON album_assets
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_album_asset_delete();

CREATE OR REPLACE FUNCTION public.audit_memory_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, op)
    SELECT 'MemoryDeleteV1', id, owner_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_memory_delete AFTER DELETE ON memories
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_memory_delete();

CREATE OR REPLACE FUNCTION public.audit_memory_asset_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, owner_id, op)
    SELECT 'MemoryToAssetDeleteV1', o.memory_id, o.asset_id, m.owner_id, 'delete'
    FROM old_rows o LEFT JOIN memories m ON m.id = o.memory_id;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_memory_asset_delete AFTER DELETE ON memory_assets
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_memory_asset_delete();

CREATE OR REPLACE FUNCTION public.audit_stack_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sync_changelog (entity_type, entity_id, owner_id, op)
    SELECT 'StackDeleteV1', id, owner_id, 'delete' FROM old_rows;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_stack_delete AFTER DELETE ON stacks
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() = 0)
    EXECUTE FUNCTION public.audit_stack_delete();

CREATE OR REPLACE FUNCTION public.audit_grant_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Album direct user revocation
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, recipient_user_id, album_id, op)
    SELECT 'AlbumUserDeleteV1', album_id, grantee_user_id, grantee_user_id, album_id, 'revoke'
    FROM old_rows
    WHERE album_id IS NOT NULL AND grantee_user_id IS NOT NULL;

    -- Partner revocation
    INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, recipient_user_id, partner_owner_id, op)
    SELECT 'PartnerDeleteV1', partner_owner_id, grantee_user_id, grantee_user_id, partner_owner_id, 'revoke'
    FROM old_rows
    WHERE partner_owner_id IS NOT NULL AND grantee_user_id IS NOT NULL;
    RETURN NULL;
END; $$;

CREATE TRIGGER trg_audit_grant_delete AFTER DELETE ON resource_grants
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
    WHEN (pg_trigger_depth() <= 1)
    EXECUTE FUNCTION public.audit_grant_delete();

-- Session Sync v2 Checkpoints
CREATE TABLE session_sync_checkpoints (
    session_id UUID NOT NULL REFERENCES sessions(id) ON UPDATE CASCADE ON DELETE CASCADE,
    entity_type TEXT NOT NULL,
    ack TEXT NOT NULL,
    is_pending_reset BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (session_id, entity_type)
);

CREATE INDEX idx_session_sync_checkpoints_update_id ON session_sync_checkpoints (update_id);
CREATE TRIGGER trg_session_sync_checkpoints_updated BEFORE UPDATE ON session_sync_checkpoints
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Hardened Zero-Broker PostgreSQL Job Queue
CREATE TABLE queue_configs (
    queue_name TEXT PRIMARY KEY,
    concurrency INTEGER NOT NULL DEFAULT 2 CHECK (concurrency >= 1),
    is_global_singleton BOOLEAN NOT NULL DEFAULT false,
    is_paused BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Seed all 19 upstream Immich queues with exact concurrency-1 global singleton rules
INSERT INTO queue_configs (queue_name, concurrency, is_global_singleton) VALUES
    ('thumbnailGeneration', 3, false),
    ('metadataExtraction', 5, false),
    ('videoConversion', 1, false),
    ('faceDetection', 2, false),
    ('facialRecognition', 1, true),
    ('smartSearch', 2, false),
    ('duplicateDetection', 1, true),
    ('backgroundTask', 5, false),
    ('storageTemplateMigration', 1, true),
    ('migration', 1, true),
    ('search', 5, false),
    ('sidecar', 5, false),
    ('library', 2, false),
    ('notifications', 5, false),
    ('backupDatabase', 1, true),
    ('ocr', 1, false),
    ('workflow', 5, false),
    ('integrityCheck', 1, true),
    ('editor', 2, false)
ON CONFLICT (queue_name) DO NOTHING;

CREATE TABLE queue_metrics (
    queue_name TEXT PRIMARY KEY REFERENCES queue_configs(queue_name) ON DELETE CASCADE,
    completed_count BIGINT NOT NULL DEFAULT 0,
    failed_count BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO queue_metrics (queue_name) SELECT queue_name FROM queue_configs ON CONFLICT DO NOTHING;

-- Completed jobs are deleted immediately (counters live in queue_metrics) to keep table compact.
CREATE TABLE job_queue (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    queue_name TEXT NOT NULL REFERENCES queue_configs(queue_name) ON DELETE CASCADE,
    job_name TEXT NOT NULL,
    payload_version SMALLINT NOT NULL DEFAULT 1,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    priority SMALLINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'waiting' CHECK (status IN ('waiting','delayed','active','failed')),
    attempts SMALLINT NOT NULL DEFAULT 0,
    max_attempts SMALLINT NOT NULL DEFAULT 3,
    dedup_key TEXT NULL,
    rerun_requested BOOLEAN NOT NULL DEFAULT false,
    lease_token UUID NULL,
    lease_expires_at TIMESTAMPTZ NULL,
    locked_by TEXT NULL,
    run_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
) WITH (fillfactor = 80);

-- Dequeue index strictly on 'waiting' rows (delayed rows are promoted by periodic promoter)
CREATE INDEX idx_job_queue_dequeue
    ON job_queue (queue_name, priority DESC, run_at ASC, id ASC)
    WHERE status = 'waiting';

-- Delayed job promotion index
CREATE INDEX idx_job_queue_delayed_promote
    ON job_queue (run_at ASC)
    WHERE status = 'delayed';

-- Stale lease reaper index
CREATE INDEX idx_job_queue_active_lease
    ON job_queue (lease_expires_at ASC)
    WHERE status = 'active';

-- Dedup strictly excludes 'active' so concurrent updates set rerun_requested instead of dropping work
CREATE UNIQUE INDEX uq_job_queue_dedup_pending
    ON job_queue (queue_name, dedup_key)
    WHERE dedup_key IS NOT NULL AND status IN ('waiting','delayed');

CREATE INDEX idx_job_queue_active_dedup
    ON job_queue (queue_name, dedup_key)
    WHERE dedup_key IS NOT NULL AND status = 'active';

CREATE INDEX idx_job_queue_failed
    ON job_queue (queue_name, updated_at DESC)
    WHERE status = 'failed';

-- Integrity reports
CREATE TABLE integrity_reports (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    type TEXT NOT NULL CHECK (type IN ('untracked_file','missing_file','checksum_mismatch')),
    path TEXT NOT NULL,
    asset_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    file_asset_id UUID NULL REFERENCES asset_files(id) ON UPDATE CASCADE ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_integrity_report_type_path UNIQUE (type, path)
);

-- Database backups registry
CREATE TABLE database_backups (
    filename TEXT PRIMARY KEY,
    file_size_in_bytes BIGINT NOT NULL DEFAULT 0,
    sha256 BYTEA NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Notifications
CREATE TABLE notifications (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    level TEXT NOT NULL DEFAULT 'info' CHECK (level IN ('success','error','warning','info')),
    type TEXT NOT NULL DEFAULT 'SystemMessage',
    title TEXT NOT NULL,
    description TEXT NULL,
    data JSONB NULL,
    read_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_notifications_user_unread ON notifications (user_id, created_at DESC) WHERE deleted_at IS NULL AND read_at IS NULL;
CREATE INDEX idx_notifications_update_id ON notifications (update_id);
CREATE TRIGGER trg_notifications_updated BEFORE UPDATE ON notifications
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- System metadata & Version history
CREATE TABLE system_metadata (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE version_history (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    version TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

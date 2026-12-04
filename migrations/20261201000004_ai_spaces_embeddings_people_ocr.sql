-- Migration 4: AI Embedding Spaces, Partitioned halfvec HNSW, VLM Captions, Detections, OCR, Cluster-Scoped People & Faces

-- Logical embedding spaces pair visual + text encoders and isolate incompatible vector spaces
CREATE TABLE embedding_spaces (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    name TEXT NOT NULL UNIQUE,
    task TEXT NOT NULL CHECK (task IN ('clip','face','caption','audio')),
    dimensions INTEGER NOT NULL CHECK (dimensions BETWEEN 32 AND 4096),
    distance_metric TEXT NOT NULL DEFAULT 'cosine' CHECK (distance_metric IN ('cosine','l2','ip')),
    is_active BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Only one active space per task at a time
CREATE UNIQUE INDEX uq_embedding_spaces_active_per_task ON embedding_spaces (task) WHERE is_active = true;

CREATE TABLE ai_models (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    embedding_space_id UUID NULL REFERENCES embedding_spaces(id) ON UPDATE CASCADE ON DELETE SET NULL,
    task TEXT NOT NULL CHECK (task IN ('clip_visual','clip_text','face_detect','face_embed','ocr','vlm_caption','object_detect','aesthetic','audio_transcribe')),
    model_name TEXT NOT NULL,
    model_version TEXT NOT NULL DEFAULT 'v1',
    provider TEXT NOT NULL DEFAULT 'immich-ml',
    is_active BOOLEAN NOT NULL DEFAULT true,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_ai_models_task_name_ver UNIQUE (task, model_name, model_version)
);

ALTER TABLE smart_albums
    ADD CONSTRAINT fk_smart_albums_semantic_space
    FOREIGN KEY (semantic_space_id) REFERENCES embedding_spaces(id) ON DELETE SET NULL;

-- LIST-partitioned asset embeddings (halfvec saves 50% RAM; per-partition expression HNSW enables zero-downtime swaps)
CREATE TABLE asset_embeddings (
    embedding_space_id UUID NOT NULL REFERENCES embedding_spaces(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    ai_model_id UUID NOT NULL REFERENCES ai_models(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    modality TEXT NOT NULL DEFAULT 'image' CHECK (modality IN ('image','video_keyframe','caption','audio')),
    frame_offset_ms INTEGER NOT NULL DEFAULT 0 CHECK (frame_offset_ms >= 0),
    embedding halfvec NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (embedding_space_id, asset_id, modality, frame_offset_ms)
) PARTITION BY LIST (embedding_space_id);

CREATE INDEX idx_asset_embeddings_asset_id ON asset_embeddings (asset_id);

-- Helper to create a dimension-checked partition with an HNSW expression index for any embedding space
CREATE OR REPLACE FUNCTION public.ensure_embedding_space_partition(p_space_id UUID, p_dims INTEGER)
RETURNS TEXT
LANGUAGE plpgsql
AS $$
DECLARE
    part_name TEXT;
    idx_name TEXT;
    clean_id TEXT;
BEGIN
    IF p_dims < 32 OR p_dims > 4096 THEN
        RAISE EXCEPTION 'Invalid embedding dimensions: %', p_dims;
    END IF;
    clean_id := replace(p_space_id::text, '-', '_');
    part_name := 'asset_embeddings_sp_' || clean_id;
    idx_name := 'idx_hnsw_' || clean_id;

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF asset_embeddings FOR VALUES IN (%L)',
        part_name, p_space_id
    );
    BEGIN
        EXECUTE format(
            'ALTER TABLE %I ADD CONSTRAINT %I CHECK (vector_dims(embedding) = %s)',
            part_name, 'chk_dims_' || clean_id, p_dims
        );
    EXCEPTION WHEN duplicate_object THEN
        NULL;
    END;
    EXECUTE format(
        'CREATE INDEX IF NOT EXISTS %I ON %I USING hnsw ((embedding::halfvec(%s)) halfvec_cosine_ops) WITH (m = 16, ef_construction = 200)',
        idx_name, part_name, p_dims
    );
    RETURN part_name;
END;
$$;

-- Seed default active CLIP (ViT-B-32, 512-d) and Face (buffalo_l, 512-d) spaces + partition
INSERT INTO embedding_spaces (id, name, task, dimensions, distance_metric, is_active)
VALUES
    ('01900000-0000-7000-8000-000000000001', 'clip-vit-b-32-512', 'clip', 512, 'cosine', true),
    ('01900000-0000-7000-8000-000000000002', 'insightface-buffalo-l-512', 'face', 512, 'cosine', true)
ON CONFLICT (name) DO NOTHING;

SELECT public.ensure_embedding_space_partition('01900000-0000-7000-8000-000000000001'::uuid, 512);

INSERT INTO ai_models (id, embedding_space_id, task, model_name, model_version, provider, is_active)
VALUES
    ('01900000-0000-7000-8000-000000000101', '01900000-0000-7000-8000-000000000001', 'clip_visual', 'ViT-B-32__openai', 'v2', 'immich-ml', true),
    ('01900000-0000-7000-8000-000000000102', '01900000-0000-7000-8000-000000000001', 'clip_text', 'ViT-B-32__openai', 'v2', 'immich-ml', true),
    ('01900000-0000-7000-8000-000000000103', '01900000-0000-7000-8000-000000000002', 'face_detect', 'buffalo_l', 'v2', 'immich-ml', true),
    ('01900000-0000-7000-8000-000000000104', '01900000-0000-7000-8000-000000000002', 'face_embed', 'buffalo_l', 'v2', 'immich-ml', true),
    ('01900000-0000-7000-8000-000000000105', NULL, 'ocr', 'PP-OCRv6_server', 'v6', 'immich-ml', true),
    ('01900000-0000-7000-8000-000000000106', NULL, 'vlm_caption', 'immich-vlm-2027', 'v1', 'immich-ml', true)
ON CONFLICT (task, model_name, model_version) DO NOTHING;

-- VLM structured captions + aesthetic/blur scoring + FTS index for Hybrid RRF
CREATE TABLE asset_captions (
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    ai_model_id UUID NOT NULL REFERENCES ai_models(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    caption TEXT NOT NULL DEFAULT '',
    detailed_description TEXT NOT NULL DEFAULT '',
    scene_tags TEXT[] NOT NULL DEFAULT '{}'::text[],
    mood TEXT NULL,
    aesthetic_score REAL NULL,
    blur_score REAL NULL,
    tsv tsvector GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(caption, '') || ' ' || coalesce(detailed_description, ''))
    ) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (asset_id, ai_model_id)
);

CREATE INDEX idx_asset_captions_tsv ON asset_captions USING gin (tsv);
CREATE INDEX idx_asset_captions_tags ON asset_captions USING gin (scene_tags);

-- Object / open-vocabulary detections
CREATE TABLE asset_detections (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    ai_model_id UUID NOT NULL REFERENCES ai_models(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    label TEXT NOT NULL,
    confidence REAL NOT NULL,
    x1 REAL NOT NULL,
    y1 REAL NOT NULL,
    x2 REAL NOT NULL,
    y2 REAL NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_asset_detections_asset ON asset_detections (asset_id);
CREATE INDEX idx_asset_detections_label ON asset_detections (label, confidence DESC);

-- Model-aware per-asset AI pipeline state (supports concurrent old + new model backfill)
CREATE TABLE asset_ai_state (
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    task TEXT NOT NULL,
    ai_model_id UUID NOT NULL REFERENCES ai_models(id) ON UPDATE CASCADE ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','completed','failed','skipped')),
    attempts SMALLINT NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    completed_at TIMESTAMPTZ NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (asset_id, task, ai_model_id)
);

CREATE INDEX idx_asset_ai_state_pending ON asset_ai_state (task, ai_model_id, status) WHERE status IN ('pending','failed');

-- Cross-user Person Groups (strictly scoped to a Cluster Group)
CREATE TABLE person_groups (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    cluster_group_id UUID NOT NULL REFERENCES cluster_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    create_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_person_groups_id_cluster UNIQUE (id, cluster_group_id)
);

CREATE INDEX idx_person_groups_cluster ON person_groups (cluster_group_id);
CREATE INDEX idx_person_groups_update_id ON person_groups (update_id);
CREATE TRIGGER trg_person_groups_updated BEFORE UPDATE ON person_groups
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Model-space centroids (batch-updated, no hot write row on person_groups)
CREATE TABLE person_group_centroids (
    person_group_id UUID NOT NULL REFERENCES person_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    embedding_space_id UUID NOT NULL REFERENCES embedding_spaces(id) ON UPDATE CASCADE ON DELETE CASCADE,
    centroid halfvec NOT NULL,
    sample_count INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (person_group_id, embedding_space_id)
);

-- Asset Faces with denormalized visibility/deleted state maintained by triggers + cluster-group DDL invariant
CREATE TABLE asset_faces (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    person_group_id UUID NULL REFERENCES person_groups(id) ON UPDATE CASCADE ON DELETE SET NULL,
    cluster_group_id UUID NOT NULL,
    image_width INTEGER NOT NULL DEFAULT 0,
    image_height INTEGER NOT NULL DEFAULT 0,
    bounding_box_x1 INTEGER NOT NULL DEFAULT 0,
    bounding_box_y1 INTEGER NOT NULL DEFAULT 0,
    bounding_box_x2 INTEGER NOT NULL DEFAULT 0,
    bounding_box_y2 INTEGER NOT NULL DEFAULT 0,
    detector_score REAL NULL,
    quality_score REAL NULL,
    landmarks JSONB NULL,
    source_type TEXT NOT NULL DEFAULT 'machine-learning' CHECK (source_type IN ('machine-learning','exif','manual')),
    is_visible BOOLEAN NOT NULL DEFAULT true,
    owner_id UUID NOT NULL,
    asset_visibility TEXT NOT NULL DEFAULT 'timeline' CHECK (asset_visibility IN ('timeline','archive','hidden','locked')),
    asset_deleted_at TIMESTAMPTZ NULL,
    deleted_at TIMESTAMPTZ NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT fk_asset_faces_owner_cluster FOREIGN KEY (owner_id, cluster_group_id)
        REFERENCES users(id, cluster_group_id) ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT fk_asset_faces_person_cluster FOREIGN KEY (person_group_id, cluster_group_id)
        REFERENCES person_groups(id, cluster_group_id) ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED
);

CREATE INDEX idx_asset_faces_asset_person ON asset_faces (asset_id, person_group_id);
CREATE INDEX idx_asset_faces_person_visible ON asset_faces (person_group_id, asset_id)
    WHERE deleted_at IS NULL AND is_visible = true;
CREATE INDEX idx_asset_faces_person_timeline ON asset_faces (person_group_id, owner_id, asset_id)
    WHERE deleted_at IS NULL AND is_visible = true AND asset_visibility = 'timeline' AND asset_deleted_at IS NULL;
CREATE INDEX idx_asset_faces_update_id ON asset_faces (update_id);

-- Maintaining triggers for asset_faces denormalized owner/visibility/deleted/cluster state
CREATE OR REPLACE FUNCTION public.asset_face_set_asset_state()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    SELECT a.owner_id, a.visibility, a.deleted_at, u.cluster_group_id
      INTO NEW.owner_id, NEW.asset_visibility, NEW.asset_deleted_at, NEW.cluster_group_id
      FROM assets a
      JOIN users u ON u.id = a.owner_id
     WHERE a.id = NEW.asset_id
       FOR SHARE OF a;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_asset_faces_before_insert
    BEFORE INSERT ON asset_faces
    FOR EACH ROW EXECUTE FUNCTION public.asset_face_set_asset_state();

CREATE OR REPLACE FUNCTION public.asset_face_update_asset_state()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    new_cluster UUID;
BEGIN
    SELECT cluster_group_id INTO new_cluster FROM users WHERE id = NEW.owner_id;
    UPDATE asset_faces
       SET owner_id = NEW.owner_id,
           asset_visibility = NEW.visibility,
           asset_deleted_at = NEW.deleted_at,
           cluster_group_id = new_cluster
     WHERE asset_id = NEW.id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_assets_sync_face_state
    AFTER UPDATE ON assets
    FOR EACH ROW
    WHEN ((OLD.owner_id, OLD.visibility, OLD.deleted_at) IS DISTINCT FROM (NEW.owner_id, NEW.visibility, NEW.deleted_at))
    EXECUTE FUNCTION public.asset_face_update_asset_state();

CREATE TRIGGER trg_asset_faces_updated
    BEFORE UPDATE ON asset_faces
    FOR EACH ROW
    WHEN ((OLD.owner_id, OLD.asset_visibility, OLD.asset_deleted_at, OLD.cluster_group_id)
          IS NOT DISTINCT FROM
          (NEW.owner_id, NEW.asset_visibility, NEW.asset_deleted_at, NEW.cluster_group_id))
    EXECUTE FUNCTION public.set_updated_at_and_id();

-- Model-aware Face Embeddings (supports concurrent face models)
CREATE TABLE face_embeddings (
    face_id UUID NOT NULL REFERENCES asset_faces(id) ON UPDATE CASCADE ON DELETE CASCADE,
    embedding_space_id UUID NOT NULL REFERENCES embedding_spaces(id) ON UPDATE CASCADE ON DELETE CASCADE,
    ai_model_id UUID NOT NULL REFERENCES ai_models(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    embedding halfvec NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (face_id, embedding_space_id)
);

CREATE INDEX idx_face_embeddings_default_512
    ON face_embeddings
    USING hnsw ((embedding::halfvec(512)) halfvec_cosine_ops)
    WITH (m = 16, ef_construction = 200)
    WHERE embedding_space_id = '01900000-0000-7000-8000-000000000002'::uuid;

-- Per-user Person Profiles (strictly in same cluster group as person_group)
CREATE TABLE person_profiles (
    owner_id UUID NOT NULL,
    person_group_id UUID NOT NULL,
    cluster_group_id UUID NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    thumbnail_path TEXT NOT NULL DEFAULT '',
    face_asset_id UUID NULL REFERENCES asset_faces(id) ON UPDATE CASCADE ON DELETE SET NULL,
    birth_date DATE NULL CHECK (birth_date IS NULL OR birth_date <= CURRENT_DATE),
    is_hidden BOOLEAN NOT NULL DEFAULT false,
    is_favorite BOOLEAN NOT NULL DEFAULT false,
    color TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (owner_id, person_group_id),
    CONSTRAINT fk_person_profiles_owner_cluster FOREIGN KEY (owner_id, cluster_group_id)
        REFERENCES users(id, cluster_group_id) ON UPDATE CASCADE ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT fk_person_profiles_group_cluster FOREIGN KEY (person_group_id, cluster_group_id)
        REFERENCES person_groups(id, cluster_group_id) ON UPDATE CASCADE ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
);

CREATE INDEX idx_person_profiles_name_trgm ON person_profiles USING gin (public.f_unaccent(name) gin_trgm_ops);
CREATE INDEX idx_person_profiles_update_id ON person_profiles (update_id);
CREATE TRIGGER trg_person_profiles_updated BEFORE UPDATE ON person_profiles
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Non-destructive cross-user Person Merge Ledger (per-face rows, no cycles, clean undo)
CREATE TABLE person_group_merges (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    cluster_group_id UUID NOT NULL REFERENCES cluster_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    source_person_group_id UUID NOT NULL,
    target_person_group_id UUID NOT NULL,
    merged_by_user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    previous_profiles JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (source_person_group_id <> target_person_group_id),
    CONSTRAINT fk_merge_target_cluster FOREIGN KEY (target_person_group_id, cluster_group_id)
        REFERENCES person_groups(id, cluster_group_id) ON UPDATE CASCADE ON DELETE CASCADE
);

CREATE TABLE person_group_merge_faces (
    merge_id UUID NOT NULL REFERENCES person_group_merges(id) ON UPDATE CASCADE ON DELETE CASCADE,
    face_id UUID NOT NULL REFERENCES asset_faces(id) ON UPDATE CASCADE ON DELETE CASCADE,
    previous_person_group_id UUID NOT NULL,
    PRIMARY KEY (merge_id, face_id)
);

-- PP-OCRv6 regions & normalized text search
CREATE TABLE asset_ocr (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    x1 REAL NOT NULL,
    y1 REAL NOT NULL,
    x2 REAL NOT NULL,
    y2 REAL NOT NULL,
    x3 REAL NOT NULL,
    y3 REAL NOT NULL,
    x4 REAL NOT NULL,
    y4 REAL NOT NULL,
    box_score REAL NOT NULL,
    text_score REAL NOT NULL,
    text TEXT NOT NULL,
    language TEXT NULL,
    is_visible BOOLEAN NOT NULL DEFAULT true,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_asset_ocr_asset_id ON asset_ocr (asset_id);
CREATE INDEX idx_asset_ocr_update_id ON asset_ocr (update_id);
CREATE TRIGGER trg_asset_ocr_updated BEFORE UPDATE ON asset_ocr
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE ocr_search (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    text TEXT NOT NULL,
    tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED
);

CREATE INDEX idx_ocr_search_trgm ON ocr_search USING gin (public.f_unaccent(text) gin_trgm_ops);
CREATE INDEX idx_ocr_search_tsv ON ocr_search USING gin (tsv);

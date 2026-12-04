-- Migration 3: Albums, Smart Albums, Memories, Tags, Activities (all resources own explicit owner_id NOT NULL)

CREATE TABLE albums (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    album_name TEXT NOT NULL DEFAULT 'Untitled Album',
    description TEXT NOT NULL DEFAULT '',
    album_thumbnail_asset_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE SET NULL,
    is_activity_enabled BOOLEAN NOT NULL DEFAULT true,
    asset_order TEXT NOT NULL DEFAULT 'desc' CHECK (asset_order IN ('asc','desc')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_albums_owner_id ON albums (owner_id);
CREATE INDEX idx_albums_update_id ON albums (update_id);
CREATE TRIGGER trg_albums_updated BEFORE UPDATE ON albums
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE album_assets (
    album_id UUID NOT NULL REFERENCES albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    added_by_user_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    create_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (album_id, asset_id)
);

CREATE INDEX idx_album_assets_asset_id ON album_assets (asset_id, album_id);
CREATE INDEX idx_album_assets_update_id ON album_assets (update_id);
CREATE TRIGGER trg_album_assets_updated BEFORE UPDATE ON album_assets
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Smart Albums (2027 Roadmap): Search v2 AST + optional embedding-space semantic query
CREATE TABLE smart_albums (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    filter_schema_version SMALLINT NOT NULL DEFAULT 1,
    filter_ast JSONB NOT NULL,
    referenced_fields TEXT[] NOT NULL DEFAULT '{}'::text[],
    semantic_query TEXT NULL,
    semantic_space_id UUID NULL, -- FK attached in Migration 4 after embedding_spaces exists
    semantic_embedding halfvec NULL,
    semantic_threshold REAL NULL CHECK (semantic_threshold IS NULL OR (semantic_threshold >= 0.0 AND semantic_threshold <= 2.0)),
    sort_field TEXT NOT NULL DEFAULT 'fileCreatedAt' CHECK (sort_field IN ('fileCreatedAt','localDateTime','fileSizeInBytes','rating')),
    sort_direction TEXT NOT NULL DEFAULT 'desc' CHECK (sort_direction IN ('asc','desc')),
    max_assets INTEGER NULL CHECK (max_assets IS NULL OR (max_assets >= 1 AND max_assets <= 10000)),
    evaluation_mode TEXT NOT NULL DEFAULT 'materialized' CHECK (evaluation_mode IN ('live','materialized')),
    include_partner_assets BOOLEAN NOT NULL DEFAULT false,
    album_thumbnail_asset_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE SET NULL,
    is_activity_enabled BOOLEAN NOT NULL DEFAULT true,
    last_evaluated_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE INDEX idx_smart_albums_owner_id ON smart_albums (owner_id);
CREATE INDEX idx_smart_albums_fields_gin ON smart_albums USING gin (referenced_fields);
CREATE INDEX idx_smart_albums_update_id ON smart_albums (update_id);
CREATE TRIGGER trg_smart_albums_updated BEFORE UPDATE ON smart_albums
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE smart_album_assets (
    smart_album_id UUID NOT NULL REFERENCES smart_albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    relevance_score REAL NULL,
    matched_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (smart_album_id, asset_id)
);

CREATE INDEX idx_smart_album_assets_asset_id ON smart_album_assets (asset_id);

-- Memories (v3.3 on_this_day/birthday + 2027 Smart Memories strictly hidden from legacy routes)
CREATE TABLE memories (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    owner_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    type TEXT NOT NULL CHECK (type IN ('on_this_day','birthday','trip','event','people_together','season_recap','year_in_review','custom')),
    dedup_key TEXT NULL,
    data JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_saved BOOLEAN NOT NULL DEFAULT false,
    memory_at TIMESTAMPTZ NOT NULL,
    seen_at TIMESTAMPTZ NULL,
    show_at TIMESTAMPTZ NULL,
    hide_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ NULL,
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7()
);

CREATE UNIQUE INDEX uq_memories_owner_dedup ON memories (owner_id, dedup_key)
    WHERE dedup_key IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX idx_memories_owner_memory_at ON memories (owner_id, memory_at DESC) WHERE deleted_at IS NULL;
CREATE INDEX idx_memories_update_id ON memories (update_id);
CREATE TRIGGER trg_memories_updated BEFORE UPDATE ON memories
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE memory_assets (
    memory_id UUID NOT NULL REFERENCES memories(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    rank SMALLINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    PRIMARY KEY (memory_id, asset_id)
);

CREATE INDEX idx_memory_assets_asset_id ON memory_assets (asset_id);
CREATE INDEX idx_memory_assets_update_id ON memory_assets (update_id);
CREATE TRIGGER trg_memory_assets_updated BEFORE UPDATE ON memory_assets
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Hierarchical tags with closure table
CREATE TABLE tags (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    value TEXT NOT NULL,
    color TEXT NULL,
    parent_id UUID NULL REFERENCES tags(id) ON UPDATE CASCADE ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT uq_tags_user_value UNIQUE (user_id, value)
);

CREATE INDEX idx_tags_parent_id ON tags (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_tags_update_id ON tags (update_id);
CREATE TRIGGER trg_tags_updated BEFORE UPDATE ON tags
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

CREATE TABLE tag_closure (
    ancestor_id UUID NOT NULL REFERENCES tags(id) ON UPDATE CASCADE ON DELETE CASCADE,
    descendant_id UUID NOT NULL REFERENCES tags(id) ON UPDATE CASCADE ON DELETE CASCADE,
    depth INTEGER NOT NULL DEFAULT 0 CHECK (depth >= 0),
    PRIMARY KEY (ancestor_id, descendant_id)
);

CREATE INDEX idx_tag_closure_descendant ON tag_closure (descendant_id, ancestor_id);

CREATE TABLE tag_assets (
    tag_id UUID NOT NULL REFERENCES tags(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    PRIMARY KEY (tag_id, asset_id)
);

CREATE INDEX idx_tag_assets_asset_id ON tag_assets (asset_id, tag_id);

-- Activities (likes & comments on albums, materialized smart albums, or memories)
CREATE TABLE activities (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    album_id UUID NULL REFERENCES albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    smart_album_id UUID NULL REFERENCES smart_albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    memory_id UUID NULL REFERENCES memories(id) ON UPDATE CASCADE ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    comment TEXT NULL,
    is_liked BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CONSTRAINT chk_activities_single_parent CHECK (num_nonnulls(album_id, smart_album_id, memory_id) = 1),
    CONSTRAINT chk_activities_like_or_comment CHECK (
        (comment IS NULL AND is_liked = true) OR (comment IS NOT NULL AND is_liked = false)
    ),
    CONSTRAINT fk_activities_album_asset FOREIGN KEY (album_id, asset_id)
        REFERENCES album_assets(album_id, asset_id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX uq_activities_album_like ON activities (album_id, user_id, COALESCE(asset_id, '00000000-0000-0000-0000-000000000000'::uuid))
    WHERE is_liked = true AND album_id IS NOT NULL;
CREATE UNIQUE INDEX uq_activities_smart_album_like ON activities (smart_album_id, user_id, COALESCE(asset_id, '00000000-0000-0000-0000-000000000000'::uuid))
    WHERE is_liked = true AND smart_album_id IS NOT NULL;
CREATE UNIQUE INDEX uq_activities_memory_like ON activities (memory_id, user_id, COALESCE(asset_id, '00000000-0000-0000-0000-000000000000'::uuid))
    WHERE is_liked = true AND memory_id IS NOT NULL;
CREATE INDEX idx_activities_update_id ON activities (update_id);
CREATE TRIGGER trg_activities_updated BEFORE UPDATE ON activities
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Migration 5: Unified Single-Source-of-Truth Sharing (`resource_grants`), Partner Preferences, Shared Links & Read-Only Legacy Views

-- Single writable grant table for user & user_group sharing with exclusive-arc FKs (no orphan rows, full ON DELETE CASCADE)
-- Note: Ownership lives on each resource's `owner_id` column, NOT in resource_grants.
CREATE TABLE resource_grants (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),

    -- Exclusive-arc resource target (exactly one MUST be non-null)
    album_id UUID NULL REFERENCES albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    smart_album_id UUID NULL REFERENCES smart_albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    memory_id UUID NULL REFERENCES memories(id) ON UPDATE CASCADE ON DELETE CASCADE,
    library_id UUID NULL REFERENCES libraries(id) ON UPDATE CASCADE ON DELETE CASCADE,
    person_group_id UUID NULL REFERENCES person_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    partner_owner_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,

    -- Exclusive-arc grantee principal (exactly one MUST be non-null)
    grantee_user_id UUID NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    grantee_group_id UUID NULL REFERENCES user_groups(id) ON UPDATE CASCADE ON DELETE CASCADE,

    role TEXT NOT NULL CHECK (role IN ('editor','contributor','viewer')),

    -- Typed capabilities (no untyped JSONB drift)
    can_download BOOLEAN NOT NULL DEFAULT true,
    can_upload BOOLEAN NOT NULL DEFAULT false,
    can_comment BOOLEAN NOT NULL DEFAULT true,
    can_see_exif BOOLEAN NOT NULL DEFAULT true,
    can_see_people BOOLEAN NOT NULL DEFAULT false,

    granted_by_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NULL,
    create_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),

    CONSTRAINT chk_grants_single_resource CHECK (
        num_nonnulls(album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id) = 1
    ),
    CONSTRAINT chk_grants_single_principal CHECK (
        num_nonnulls(grantee_user_id, grantee_group_id) = 1
    ),
    CONSTRAINT chk_grants_no_self_partner CHECK (
        partner_owner_id IS NULL OR grantee_user_id IS NULL OR partner_owner_id <> grantee_user_id
    ),
    CONSTRAINT chk_grants_partner_user_only CHECK (
        partner_owner_id IS NULL OR grantee_user_id IS NOT NULL
    )
);

-- Uniqueness per (resource, principal)
CREATE UNIQUE INDEX uq_grant_album_user ON resource_grants (album_id, grantee_user_id) WHERE album_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_album_group ON resource_grants (album_id, grantee_group_id) WHERE album_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_smart_album_user ON resource_grants (smart_album_id, grantee_user_id) WHERE smart_album_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_smart_album_group ON resource_grants (smart_album_id, grantee_group_id) WHERE smart_album_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_memory_user ON resource_grants (memory_id, grantee_user_id) WHERE memory_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_memory_group ON resource_grants (memory_id, grantee_group_id) WHERE memory_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_library_user ON resource_grants (library_id, grantee_user_id) WHERE library_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_library_group ON resource_grants (library_id, grantee_group_id) WHERE library_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_person_user ON resource_grants (person_group_id, granted_by_id, grantee_user_id) WHERE person_group_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_person_group ON resource_grants (person_group_id, granted_by_id, grantee_group_id) WHERE person_group_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_asset_user ON resource_grants (asset_id, grantee_user_id) WHERE asset_id IS NOT NULL AND grantee_user_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_asset_group ON resource_grants (asset_id, grantee_group_id) WHERE asset_id IS NOT NULL AND grantee_group_id IS NOT NULL;
CREATE UNIQUE INDEX uq_grant_partner ON resource_grants (partner_owner_id, grantee_user_id) WHERE partner_owner_id IS NOT NULL AND grantee_user_id IS NOT NULL;

CREATE INDEX idx_grants_grantee_user ON resource_grants (grantee_user_id) WHERE grantee_user_id IS NOT NULL;
CREATE INDEX idx_grants_grantee_group ON resource_grants (grantee_group_id) WHERE grantee_group_id IS NOT NULL;
CREATE INDEX idx_grants_expires_at ON resource_grants (expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX idx_grants_create_id ON resource_grants (create_id);
CREATE INDEX idx_grants_update_id ON resource_grants (update_id);

CREATE TRIGGER trg_resource_grants_updated BEFORE UPDATE ON resource_grants
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Grantee-owned partner preference (in_timeline belongs to the recipient, not the grantor)
CREATE TABLE partner_preferences (
    shared_by_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    shared_with_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    in_timeline BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    update_id UUID NOT NULL DEFAULT public.immich_uuid_v7(),
    CHECK (shared_by_id <> shared_with_id),
    PRIMARY KEY (shared_by_id, shared_with_id)
);

CREATE INDEX idx_partner_preferences_update_id ON partner_preferences (update_id);
CREATE TRIGGER trg_partner_preferences_updated BEFORE UPDATE ON partner_preferences
    FOR EACH ROW EXECUTE FUNCTION public.set_updated_at_and_id();

-- Shared Links: single authoritative definition of public link scope (strict type-to-target CHECK)
CREATE TABLE shared_links (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    user_id UUID NOT NULL REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE,
    key BYTEA NOT NULL UNIQUE,
    slug TEXT NULL UNIQUE,
    type TEXT NOT NULL CHECK (type IN ('ALBUM','INDIVIDUAL','SMART_ALBUM','MEMORY')),
    album_id UUID NULL REFERENCES albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    smart_album_id UUID NULL REFERENCES smart_albums(id) ON UPDATE CASCADE ON DELETE CASCADE,
    memory_id UUID NULL REFERENCES memories(id) ON UPDATE CASCADE ON DELETE CASCADE,
    description TEXT NULL,
    password_hash TEXT NULL,
    expires_at TIMESTAMPTZ NULL,
    allow_upload BOOLEAN NOT NULL DEFAULT false,
    allow_download BOOLEAN NOT NULL DEFAULT true,
    show_exif BOOLEAN NOT NULL DEFAULT true,
    show_people BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT chk_shared_link_target CHECK (
        (type = 'ALBUM' AND album_id IS NOT NULL AND smart_album_id IS NULL AND memory_id IS NULL) OR
        (type = 'INDIVIDUAL' AND album_id IS NULL AND smart_album_id IS NULL AND memory_id IS NULL) OR
        (type = 'SMART_ALBUM' AND album_id IS NULL AND smart_album_id IS NOT NULL AND memory_id IS NULL) OR
        (type = 'MEMORY' AND album_id IS NULL AND smart_album_id IS NULL AND memory_id IS NOT NULL)
    )
);

CREATE INDEX idx_shared_links_user_id ON shared_links (user_id);

-- Attach upload_sessions.shared_link_id FK now that shared_links exists
ALTER TABLE upload_sessions
    ADD CONSTRAINT fk_upload_sessions_shared_link
    FOREIGN KEY (shared_link_id) REFERENCES shared_links(id) ON DELETE SET NULL;

CREATE TABLE shared_link_assets (
    shared_link_id UUID NOT NULL REFERENCES shared_links(id) ON UPDATE CASCADE ON DELETE CASCADE,
    asset_id UUID NOT NULL REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    PRIMARY KEY (shared_link_id, asset_id)
);

CREATE INDEX idx_shared_link_assets_asset_id ON shared_link_assets (asset_id);

-- Read-only legacy projection views (ZERO dual-write drift!)
-- 1) Effective album users: owner + direct user grants + expanded group members with GREATEST(grant.create_id, member.create_id)
CREATE OR REPLACE VIEW v_album_users AS
SELECT
    a.id AS album_id,
    a.owner_id AS user_id,
    'owner'::text AS role,
    a.created_at,
    a.updated_at,
    a.id AS create_id,
    a.update_id
FROM albums a
WHERE a.deleted_at IS NULL
UNION ALL
SELECT
    rg.album_id,
    rg.grantee_user_id AS user_id,
    CASE WHEN rg.role = 'contributor' THEN 'editor' ELSE rg.role END AS role,
    rg.created_at,
    rg.updated_at,
    rg.create_id,
    rg.update_id
FROM resource_grants rg
WHERE rg.album_id IS NOT NULL
  AND rg.grantee_user_id IS NOT NULL
  AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
UNION ALL
SELECT
    rg.album_id,
    ugm.user_id,
    CASE WHEN rg.role = 'contributor' THEN 'editor' ELSE rg.role END AS role,
    GREATEST(rg.created_at, ugm.joined_at) AS created_at,
    GREATEST(rg.updated_at, ugm.updated_at) AS updated_at,
    GREATEST(rg.create_id, ugm.create_id) AS create_id,
    GREATEST(rg.update_id, ugm.update_id) AS update_id
FROM resource_grants rg
JOIN user_groups ug ON ug.id = rg.grantee_group_id AND ug.deleted_at IS NULL
JOIN user_group_members ugm ON ugm.group_id = ug.id
WHERE rg.album_id IS NOT NULL
  AND rg.grantee_group_id IS NOT NULL
  AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp());

-- 2) Effective partners view joining partner_owner_id grants with grantee-owned partner_preferences
CREATE OR REPLACE VIEW v_partners AS
SELECT
    rg.partner_owner_id AS shared_by_id,
    rg.grantee_user_id AS shared_with_id,
    COALESCE(pp.in_timeline, false) AS in_timeline,
    rg.created_at,
    GREATEST(rg.updated_at, COALESCE(pp.updated_at, rg.updated_at)) AS updated_at,
    rg.create_id,
    GREATEST(rg.update_id, COALESCE(pp.update_id, rg.update_id)) AS update_id
FROM resource_grants rg
LEFT JOIN partner_preferences pp
  ON pp.shared_by_id = rg.partner_owner_id
 AND pp.shared_with_id = rg.grantee_user_id
WHERE rg.partner_owner_id IS NOT NULL
  AND rg.grantee_user_id IS NOT NULL
  AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp());

-- 3) Effective person shares (restricted strictly to recipients in the same cluster_group)
CREATE OR REPLACE VIEW v_person_shares AS
SELECT
    rg.person_group_id,
    rg.granted_by_id AS shared_by_id,
    rg.grantee_user_id AS shared_with_id,
    CASE WHEN rg.role = 'contributor' THEN 'editor' ELSE rg.role END AS role,
    rg.created_at,
    rg.updated_at,
    rg.update_id
FROM resource_grants rg
JOIN person_groups pg ON pg.id = rg.person_group_id
JOIN users u ON u.id = rg.grantee_user_id AND u.cluster_group_id = pg.cluster_group_id
WHERE rg.person_group_id IS NOT NULL
  AND rg.grantee_user_id IS NOT NULL
  AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
UNION ALL
SELECT
    rg.person_group_id,
    rg.granted_by_id AS shared_by_id,
    ugm.user_id AS shared_with_id,
    CASE WHEN rg.role = 'contributor' THEN 'editor' ELSE rg.role END AS role,
    GREATEST(rg.created_at, ugm.joined_at) AS created_at,
    GREATEST(rg.updated_at, ugm.updated_at) AS updated_at,
    GREATEST(rg.update_id, ugm.update_id) AS update_id
FROM resource_grants rg
JOIN person_groups pg ON pg.id = rg.person_group_id
JOIN user_groups ug ON ug.id = rg.grantee_group_id AND ug.deleted_at IS NULL
JOIN user_group_members ugm ON ugm.group_id = ug.id
JOIN users u ON u.id = ugm.user_id AND u.cluster_group_id = pg.cluster_group_id
WHERE rg.person_group_id IS NOT NULL
  AND rg.grantee_group_id IS NOT NULL
  AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp());

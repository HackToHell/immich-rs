# immich-rs: Ground-Up 2027 Rust Architecture & Implementation Plan (v2 — Post Opus 5.5 Review)

## 1. Mission, Scope & 2027 Architectural Tenets

`immich-rs` is a ground-up greenfield Rust implementation of the [Immich](https://github.com/immich-app/immich) server (`v3.4.2` wire baseline: **287 OpenAPI operations across 42 tags**, **172 permissions**, **19 queues**, **67 jobs**, **63 sync entity types**, **Socket.IO 4**, **Extism WASM plugins**) plus **7 of the 8** [Immich Roadmap](https://immich.app/roadmap) `Soon™` capabilities, built around **AI-native multimodal intelligence** and **unified, group-first sharing**.

### Explicit Scope Decisions
- **iCloud Import**: Explicitly **descoped** per user instruction (not implemented).
- **In-Place Migration from Legacy Immich DB**: **Out of scope** (greenfield ground-up 2027 PostgreSQL 17+ schema; wire-compatible with Immich v3.4.2 clients over HTTP, NDJSON Sync v2, HLS, and Socket.IO 4).
- **Legacy Wire Compatibility Rule**: All v3.4.2 endpoints and v1/v2/v3 sync entity types strictly emit upstream v3.4.2 enum values (`MemoryType` = `on_this_day | birthday`, `SharedLinkType` = `ALBUM | INDIVIDUAL`). New 2027 variants (`trip`, `event`, `people_together`, `season_recap`, `year_in_review`, `SMART_ALBUM`, `MEMORY`) are exposed strictly on v2027 endpoints or opt-in sync request types so existing clients never break deserialization.

### Core Design Principles
1. **Embedding-Space-Keyed AI Data Model**: Embeddings are keyed by logical `embedding_spaces` (pairing visual + text encoders) rather than raw dimensions, stored in LIST-partitioned dimensionless `halfvec` tables on PostgreSQL 17 + `pgvector >= 0.8` with per-partition expression HNSW indexes (`USING hnsw ((embedding::halfvec(N)) halfvec_cosine_ops)`), `SET LOCAL hnsw.iterative_scan = relaxed_order` + bounded `hnsw.max_scan_tuples`, zero-downtime partition-swap re-indexing, and Reciprocal Rank Fusion (RRF) hybrid search.
2. **Single Source of Truth for Sharing**: Every resource table (`albums`, `smart_albums`, `memories`, `libraries`) owns an explicit `owner_id NOT NULL`. All user and user-group sharing lives in a single exclusive-arc `resource_grants` table (typed nullable FKs + `CHECK (num_nonnulls(...) = 1)` + `ON DELETE CASCADE` + typed capability booleans + `create_id`). Shared links live exclusively in `shared_links` + `shared_link_assets` with strict type-target `CHECK` constraints. Legacy shapes (`album_users`, `partners`, `person_shares`) are read-only SQL views/projections—zero dual-write drift.
3. **Commit-Order-Safe Sync v2 & Trigger-Captured Tombstones**: Statement-level `AFTER DELETE` triggers with `pg_trigger_depth()` guards cover all 16 upstream audited relations plus grant/group revocations. `sync_changelog` uses `txid xid8 DEFAULT pg_current_xact_id()` and streams only rows where `txid < pg_snapshot_xmin(pg_current_snapshot())` with `(txid, seq)` ordering so concurrent slow transactions are never skipped. Changelog stores keys only (no stale `payload JSONB` snapshots) and uses typed scope columns with btree indexes.
4. **Hardened Zero-Broker Postgres Job Queue**: `job_queue` uses `FOR UPDATE SKIP LOCKED` with lease fencing (`lease_token`, `lease_expires_at`), partial index on `WHERE status = 'waiting'` only, delayed-job promoter, delete-on-completion + `queue_metrics` counters (preventing bloat), dedup excluding `active` with `rerun_requested` coalescing, pause enforced inside dequeue SQL, per-queue single-consumer advisory locks for upstream's 4 concurrency-1 queues (`facialRecognition`, `storageTemplateMigration`, `duplicateDetection`, `backupDatabase`), transactional `JobQueue::enqueue(&mut Tx, Job)`, and coalesced `NOTIFY` (<= 1/50ms per queue) + dedicated `LISTEN` connection + polling fallback.
5. **Single Access-Checked Search Compiler & Atomic Locked Vault**: One frozen `AssetScope` + `compile_search` engine in `immich-db` serves Search v2, Smart Albums, Smart Memories, and Workflows, access-checking every referenced `albumIds`, `tagIds`, and `personIds`. One atomic `lock_assets` routine strips newly locked assets from every derived relation (`album_assets`, `smart_album_assets`, `memory_assets`, `shared_link_assets`, asset grants, album covers, cross-user feature faces) and is verified by an exhaustive locked-vault leak test from Phase 0 onward.
6. **Timeout, Progress & Rate-Limit Discipline**: Every DB transaction sets `statement_timeout`, `lock_timeout`, and `idle_in_transaction_session_timeout`; streams/uploads/ZIPs/transcodes/backups use idle/progress-bounded timeouts; subprocesses (FFmpeg/FFprobe/ExifTool/pg_dump) run with `-protocol_whitelist file`, sandboxing, and kill-on-timeout + startup orphan reaping; Extism WASM plugins run with aligned fuel/memory/epoch limits and SSRF IP validation; sensitive auth/PIN/shared-link routes enforce token-bucket rate limiting and lockout.

---

## 2. Complete Feature Matrix (Immich v3.4.2 + 7 Roadmap Features)

### A. Immich v3.4.2 Parity (All 287 OpenAPI Operations / 42 Tags / 172 Permissions)
- **Auth & Security**: Argon2id password/PIN hashing, SHA-256 session tokens & API keys (all 172 upstream permissions + v2027 permissions), OAuth2/OIDC (PKCE S256 + backchannel logout using `reqwest 0.13`), WebAuthn Passkeys (`webauthn-rs`), Auth Codes, PIN-locked Private Vault, rate limiting & lockout on login/PIN/shared-link password/slug/auth-challenges/shared-link uploads, strict CSP + `nosniff` headers.
- **Users & Admin**: Full user lifecycle, quotas (with reservation on upload), storage labels, avatars, preferences, onboarding, calendar heatmap, soft-delete/restore, admin session inspection, licenses.
- **Assets, Media, Edits & HLS**: Single/bulk upload + IETF RUFH resumable chunked uploads (`partial` asset, `Upload-Length` quota reservation, `Repr-Digest`, per-upload advisory lock, 72h cleanup, plus optional TUS headers), SHA-1 + SHA-256 deduplication, non-destructive edits (`asset_edits`), RAW/HEIC/image processing behind pluggable decoder/metadata traits + killable subprocesses, FFmpeg hardware-accelerated transcoding (`-protocol_whitelist file`, rejecting `hls`/`concat` demuxers), adaptive HLS streaming (principal-bound sessions, per-segment re-auth, strict `init.mp4`/`seg_<n>.m4s` validation, global & per-user transcode semaphores), Live Photos & Android Motion Photos, XMP sidecars.
- **Sharing, Albums, People & Cluster Groups**: Unified `resource_grants` + read-only legacy projections, Albums, Partners (grantee-owned `partner_preferences.in_timeline`), Shared Links (single target definition + CHECK), Activities (with composite FK to `album_assets` + like/comment CHECK), Cross-user `cluster_groups` with DDL-enforced cluster-group membership invariants + per-cluster-group advisory lock + per-face non-destructive merge ledger (`person_group_merges` + `person_group_merge_faces`).
- **Search v2, Timeline, Views, Tags, Stacks, Duplicates, Memories, Libraries**: Exact Search v2 structured AST + legacy flat compat + Hybrid RRF Smart Search (bounded snapshot cursor / offset), Time Buckets, Folder Views, Trash, Hierarchical Tags (`tag_closure`), Manual & Auto Stacks (with rejected-pair memory + max stack time span + DEFERRABLE primary membership FK), Duplicates, On-This-Day & Birthday Memories, External Libraries + filesystem watcher (`notify`) + `move_history` crash-safe storage-template moves.
- **Workflows, Extism Plugins, Sync v2, Socket.IO 4, Ops**: Extism WASM plugin host (aligned fuel/memory/epoch limits + connect-time SSRF private/link-local/metadata IP check) + native workflow steps, Sync v2 NDJSON streaming + checkpoint acks (`type|updateId|extraId`) + 30-day `SyncResetV1`, **Socket.IO 4** (`socketioxide`) with upstream event names, Queues/Jobs admin, Notifications + SMTP (`lettre`), Integrity reports, DB Backup/Restore + Maintenance mode, Public/User/Admin layered config, OpenTelemetry metrics.

### B. 7 Roadmap (`Soon™`) Features Built Ground-Up
1. **User Groups** (`/api/user-groups`): Flat (non-nested) groups with `owner_id NOT NULL`, membership changes restricted to group owner (preventing admin privilege escalation), owner-deletion transfer/archive rule, and automatic grant backfill/revocation fanout on join/leave.
2. **Better Sharing** (`/api/sharing/grants`): Unified exclusive-arc grant matrix (role x resource capabilities), AI-derived fields (`captions`, `ocr`, `detections`, `pois`) gated behind `show_exif`/`show_people`, grant expiry sweeper emitting revocations, digested group notifications.
3. **Resumable Chunked Uploads** (IETF RUFH `/api/uploads` + `/api/assets` integration, optional TUS compat): Hidden `partial` asset created up front with quota reservation, per-upload advisory lock, `Repr-Digest` verification, idempotent completion, S3 multipart mapping, Live Photo pairing, 72h partial reaper, per-shared-link session cap.
4. **Automatic Stacking** (`/api/stacks/auto-rules`, `POST /api/stacks/auto-run`): Multi-signal burst/edit/RAW+JPEG stacking with `stack_rejected_pairs` (manual unstacks stick), capped total span (default 15s) to prevent transitive chaining, deterministic priority order (Live Photo > Mobile Edit > RAW+JPEG > Burst > Duplicate), deferred primary selection until quality signals settle.
5. **Smart Memories** (`/api/memories/smart/generate`): Strictly owner-scoped (`trip`, `event`, `people_together`, `season_recap`, `year_in_review`), stable dedup key `(owner_id, type, window_key)`, structured localized `data` JSON (no server-baked prose titles), opt-in home-location inference, MMR diversity selection, hidden from legacy v3.4.2 routes.
6. **Smart Albums** (`/api/smart-albums`): Versioned Search v2 `filter_ast` (`schema_version: 1`) + optional model-space semantic query (`semantic_space_id`, `semantic_embedding`), materialized as non-elevated owner service principal (locked assets impossible), owner-only default universe when shared (prevents accidental transitive re-sharing of partner photos), `live` mode forbidden on shared links, field-indexed debounced incremental refresh, no smart-album referencing smart-album (acyclic).
7. **Reverse Geocoding v2** (`/api/map/reverse-geocode`, `/api/geo/v2/*`): Regional/on-disk PostgreSQL spatial index (`earthdistance`/`cube` — single extension family, no mixed PostGIS) for `geo_addresses` (house numbers + streets) & `geo_pois` (with dataset version metadata & ODbL/CC-BY provenance), in-memory `rstar` R-Tree strictly for compact `geo_admin_places`, `naturalearth_countries` offshore fallback, POIs gated by `show_exif`, `asset_exif` city/state/country maintained as a projection respecting `locked_properties`.

---

## 3. PostgreSQL 17+ Schema Architecture (7 Sequential Migrations)

All migrations live in `migrations/` and are verified against live PostgreSQL 17 + `pgvector 0.8.7` from Phase 0 onward. All expression indexes use schema-qualified `IMMUTABLE` SQL wrappers (`public.f_unaccent`, `public.ll_to_earth_public`) so `pg_dump`/`pg_restore` with empty `search_path` always succeeds.

1. `20261201000001_extensions_and_identity.sql`:
   - Extensions (`pgcrypto`, `pg_trgm`, `unaccent`, `vector`, `cube`, `earthdistance`) + immutable wrappers `f_unaccent`, `ll_to_earth_public`, `immich_uuid_v7()`.
   - `cluster_groups`, `users` (`cluster_group_id NOT NULL`, `UNIQUE (id, cluster_group_id)`), `user_metadata`, `sessions`, `api_keys`, `passkeys`, `auth_challenges`, `user_groups` (`owner_id NOT NULL`, flat/non-nested), `user_group_members` (`create_id`, `role IN ('member','admin')` — owner lives on `user_groups.owner_id`), `cluster_group_requests`.
2. `20261201000002_assets_uploads_stacks_libraries.sql`:
   - `libraries` (`owner_id NOT NULL`), `stacks` (`owner_id NOT NULL`, `primary_asset_id`), `assets` (`status IN ('partial','active','trashed','deleted')`, `checksum_sha1 BYTEA NOT NULL`, `checksum_sha256 BYTEA`, `UNIQUE (id, stack_id)` for DEFERRABLE composite FK from `stacks(primary_asset_id, id)`), `stack_rejected_pairs`, `asset_exif`, `asset_files`, `asset_audio`, `asset_video`, `asset_keyframes`, `asset_edits`, `asset_metadata`, `upload_sessions` (RUFH + TUS fields, no `library_id`, relative storage keys only), `upload_chunks`, `auto_stack_rules`, `move_history` (`UNIQUE (new_path)`).
3. `20261201000003_albums_smart_albums_memories_tags.sql`:
   - `albums` (`owner_id NOT NULL`), `album_assets`, `smart_albums` (`owner_id NOT NULL`, `filter_schema_version SMALLINT DEFAULT 1`, `filter_ast JSONB`, `semantic_space_id UUID`, `semantic_embedding halfvec`, `include_partner_assets BOOL DEFAULT false`), `smart_album_assets`, `memories` (`owner_id NOT NULL`, `dedup_key TEXT`, `UNIQUE (owner_id, dedup_key)` where `dedup_key IS NOT NULL`), `memory_assets` (with `update_id`), `tags`, `tag_closure`, `tag_assets`, `activities` (composite FK `(album_id, asset_id) -> album_assets` ON DELETE CASCADE + like/comment CHECK + parent CHECK).
4. `20261201000004_ai_spaces_embeddings_people_ocr.sql`:
   - `embedding_spaces (id UUID PK, name TEXT UNIQUE, task TEXT, dimensions INT, distance_metric TEXT, is_active BOOL, created_at)` + `ai_models (id UUID PK, embedding_space_id UUID FK NULL, task TEXT, model_name TEXT, model_version TEXT, provider TEXT, is_active BOOL, config JSONB)`.
   - `asset_embeddings` LIST-partitioned by `embedding_space_id` (`PRIMARY KEY (embedding_space_id, asset_id, modality, frame_offset_ms)`, dimensionless `embedding halfvec NOT NULL`) + helper function `ensure_embedding_space_partition(space_id UUID, dims INT)` creating partition + `CHECK (vector_dims(embedding) = dims)` + HNSW expression index! Default seed space (`ViT-B-32`, 512-d) partition created in migration.
   - `asset_captions` (`tsv` GIN), `asset_detections`, `asset_ai_state` (`PK (asset_id, task, ai_model_id)`).
   - `person_groups` (`cluster_group_id NOT NULL`, `UNIQUE (id, cluster_group_id)`), `person_group_centroids (person_group_id, embedding_space_id, centroid halfvec)`, `person_group_merges` + `person_group_merge_faces (merge_id, face_id FK ON DELETE CASCADE, previous_person_group_id)`, `person_profiles` (composite DEFERRABLE FK to `users(id, cluster_group_id)` and `person_groups(id, cluster_group_id)`, FK `face_asset_id -> asset_faces(id) ON DELETE SET NULL`), `asset_faces` (maintaining triggers `asset_face_set_asset_state` with `FOR SHARE` and `asset_face_update_asset_state`), `face_embeddings (face_id, embedding_space_id, embedding halfvec, PK(face_id, embedding_space_id))` + default 512-d HNSW index.
   - `asset_ocr`, `ocr_search` (trigram + `tsv`).
5. `20261201000005_unified_sharing_and_views.sql`:
   - `resource_grants`: single writable store for user & user_group sharing! Exclusive-arc resource FKs (`album_id`, `smart_album_id`, `memory_id`, `library_id`, `person_group_id`, `asset_id`, `partner_owner_id` with `CHECK (num_nonnulls(...) = 1)` and `ON DELETE CASCADE`), exclusive-arc principal FKs (`grantee_user_id`, `grantee_group_id` with `CHECK (num_nonnulls(...) = 1)` and `ON DELETE CASCADE`), `role IN ('editor','contributor','viewer')`, typed capability booleans (`can_download`, `can_upload`, `can_comment`, `can_see_exif`, `can_see_people`), `create_id`, `update_id`, `expires_at`.
   - `partner_preferences (shared_by_id UUID FK, shared_with_id UUID FK, in_timeline BOOL DEFAULT false, updated_at, update_id, PK(shared_by_id, shared_with_id))`.
   - `shared_links` (single link target definition with FKs to `albums`, `smart_albums`, `memories` + CHECK matching `type`) + `shared_link_assets`.
   - Read-only projection views: `v_album_users`, `v_partners`, `v_person_shares` (expanding group memberships with `GREATEST(grant.create_id, member.create_id)`).
6. `20261201000006_geodata_v2.sql`:
   - `geo_datasets (name TEXT PK, version TEXT, license TEXT, imported_at TIMESTAMPTZ, record_count BIGINT)`.
   - `geo_admin_places`, `geo_addresses` (with GiST `ll_to_earth_public(latitude, longitude)` index), `geo_pois` (with GiST `ll_to_earth_public(latitude, longitude)` index), `naturalearth_countries`, `asset_locations`.
7. `20261201000007_streaming_workflows_sync_jobs_ops.sql`:
   - `video_stream_sessions` (`principal_user_id`, `shared_link_id`, `asset_id`, `expires_at`), `video_stream_variants`, `video_stream_segments`.
   - `plugins`, `plugin_methods`, `workflows`, `workflow_steps`, `workflow_logs`.
   - `sync_changelog` (`seq BIGSERIAL`, `txid xid8 DEFAULT pg_current_xact_id()`, `update_id UUID`, `entity_type TEXT`, `entity_id UUID`, `op TEXT`, typed scope columns: `recipient_user_id`, `owner_id`, `album_id`, `partner_owner_id`, `cluster_group_id`, `created_at`) + btree scope indexes `(recipient_user_id, txid, seq)`, `(owner_id, txid, seq)`, `(album_id, txid, seq)`, `(cluster_group_id, txid, seq)` + statement-level `AFTER DELETE` triggers with `pg_trigger_depth()` guards covering all 16 upstream audited relations!
   - `session_sync_checkpoints`.
   - `job_queue` (`id`, `queue_name`, `job_name`, `payload_version SMALLINT`, `payload JSONB`, `priority`, `status`, `attempts`, `max_attempts`, `dedup_key`, `rerun_requested BOOL DEFAULT false`, `lease_token UUID`, `lease_expires_at TIMESTAMPTZ`, `run_at`, `locked_by`, `last_error`, `created_at`, `updated_at`) with `fillfactor = 80`, partial index on `WHERE status = 'waiting'`, partial unique dedup index on `WHERE dedup_key IS NOT NULL AND status IN ('waiting','delayed')`, `queue_configs` (seeding all 19 queues with upstream concurrency-1 flags), `queue_metrics` (completed/failed counters).
   - `integrity_reports`, `database_backups`, `notifications`, `system_metadata`, `version_history`.

---

## 4. Rust Cargo Workspace & Dependency Hygiene

### Pinned Dependency Policy (Zero Major Duplicates on Core Stack)
- `sqlx = "0.9.1"` (matches `pgvector 0.4.2`'s `>=0.8, <0.10` -> ONE `sqlx` tree).
- `extism = "1.41.0"` (provides Wasmtime + upstream Immich plugin host ABI -> NO separate `wasmtime` crate).
- `reqwest = "0.13.5"` (used by `immich-ai`, `object_store`, webhooks, and OIDC HTTP adapter -> NO `reqwest 0.12` via `openidconnect` default features).
- `socketioxide = "0.18.9"` on `axum = "0.8.9"` + `tower = "0.5.3"` + `tower-http = "0.7.1"`.
- `utoipa = "6.0.0"` + `utoipa-axum = "0.3.0"` + `utoipa-swagger-ui = "10.0.2"`.
- `governor = "0.10.4"` for auth/PIN/shared-link rate limiting.
- Runtime SQLx queries (`sqlx::query` / `sqlx::query_as` / `sqlx::QueryBuilder`) verified against live PostgreSQL 17 + pgvector 0.8.7 in `immich-testkit` (zero `.sqlx` offline cache churn across parallel worktrees).
- `[workspace.dependencies]` and `Cargo.lock` are **frozen after Phase 0**.
- Warm `target/` built in Phase 0; each Wave 1/2 worktree clones it via APFS `cp -cR` for instant builds with zero lock contention.

### Clean 16-Crate Acyclic Workspace
```text
crates/
├── immich-core/           # [Phase 0 FROZEN] Newtype IDs, 172+ Permissions, 19 Queues, 67 Jobs, 63 Sync types, Principal, ApiError, SearchFilter AST, Timeouts, Object-safe Ports (async-trait)
├── immich-config/         # [Phase 0 FROZEN] Layered config (YAML/env/DB), Public/User/Admin scopes, Storage template compiler
├── immich-db/             # [Phase 0 FROZEN] Db/Tx (statement/lock/idle timeouts), migrations, advisory locks, JobQueue (lease fencing, dedup+rerun, coalesced NOTIFY), AssetScope + compile_search, lock_assets, SyncChangelog
├── immich-api-core/       # [Phase 0 FROZEN] AppState (port trait objects), Auth<P> extractors, RateLimiter, CSP/nosniff/timeout/correlation middleware, Socket.IO emitter handle
├── immich-testkit/        # [Phase 0 FROZEN] TestDb (PG17 template clone), FakeClock, MemoryStorage, StubMl, StubGeo, TestApp, Locked-Vault Leak Test, EXPLAIN helper, OpenAPI parity checker
│
├── immich-storage/        # [Wave 1 - H1] LocalFs + S3 (object_store) backends, RUFH + TUS chunked uploads, integrity checker, streaming ZIP, move_history template migrator
├── immich-media/          # [Wave 1 - H2] Pluggable ImageDecoder/MetadataExtractor traits (image/fast_image_resize/thumbhash/kamadak-exif + exiftool subprocess adapter), pHash, non-destructive edits, hardened FFmpeg/HLS, Live/Motion photos
├── immich-assets/         # [Wave 1 - H3] Asset ingest/dedup/quota/trash/delete/copy, external library scanner/watcher, metadata orchestration, timeline buckets, folder views, auto-stacking rules
├── immich-ai/             # [Wave 1 - H4] ML v2 HTTP client (timeouts/circuit-breaker), embedding-space partition manager, cluster-group face clustering + merge ledger, OCR, VLM captions, duplicates, Smart Memories, Hybrid RRF
├── immich-geo/            # [Wave 1 - H5] Reverse Geocoding v2 (rstar admin + PG earthdistance addresses/POIs + naturalearth fallback), GeoNames/OSM importer, map viewport clustering
├── immich-sharing/        # [Wave 1 - H6] Unified ReBAC AccessEvaluator, User Groups, Albums, Smart Albums (materializer + incremental refresh), Shared People & Cluster Groups, Partners, Shared Links, Tags, Activities
├── immich-workflow/       # [Wave 1 - H7] Extism WASM plugin runner (fuel/memory/epoch + SSRF IP guard) + native steps, workflow logs, cron scheduler, Notifications + SMTP (`lettre`)
├── immich-sync/           # [Wave 1 - H8] Sync v2 NDJSON streamer (`xid8` horizon, backfills, revocations, 30d reset), Socket.IO 4 real-time hub, DB backup/restore & maintenance state machine
│
├── immich-api-auth/       # [Wave 2 - H9]  Auth, OAuth/OIDC, Passkeys, Sessions, API Keys, Users, Users (Admin), User Groups, Sharing Grants
├── immich-api-assets/     # [Wave 2 - H10] Assets, Asset Files, Asset Media, RUFH/TUS Uploads, Edits, Stacks/Auto-Stack, Trash, Download, Timeline, Folder Views
├── immich-api-sharing/    # [Wave 2 - H11] Albums, Smart Albums, Activities, Shared Links, Partners, Cluster Groups, People/Shared People, Faces, Tags
├── immich-api-discovery/  # [Wave 2 - H12] Search v2 + Smart Hybrid, Map & Geo v2, Memories & Smart Memories, Duplicates, External Libraries, AI Models & Spaces
├── immich-api-ops/        # [Wave 2 - H13] Workflows, Plugins, Queues, Jobs, Notifications, Server/Config/Metadata, Backups, Maintenance/Integrity, Sync v2, HLS Video Stream, Socket.IO
└── immich-server/         # [Phase 3 - Neon] Thin router assembler, OpenAPI aggregator + upstream diff test, CLI (`serve`, `worker`, `migrate`, `geo-import`, `integrity-check`, `openapi`), worker pool runner
```

---

## 5. Parallel Hydrogen Swarm Waves

- **Phase 0 (Neon)**: Implement & freeze `immich-core`, `immich-config`, `immich-db`, `immich-api-core`, `immich-testkit`, all 7 SQL migrations, `Cargo.lock`, plus the **worked end-to-end vertical slice** and **locked-vault leak test** passing against live PostgreSQL 17 + `pgvector 0.8.7`. Commit to `main`.
- **Wave 1 (Parallel Hydrogen Swarm — 8 isolated worktrees, `gemini-4-hydrogen`)**:
  - `H1`: `immich-storage`
  - `H2`: `immich-media`
  - `H3`: `immich-assets`
  - `H4`: `immich-ai`
  - `H5`: `immich-geo`
  - `H6`: `immich-sharing`
  - `H7`: `immich-workflow`
  - `H8`: `immich-sync` (uses frozen `AccessEvaluator` & `sync_changelog` contract from Phase 0!)
- **Phase 1.5 (Neon)**: Merge H1-H8 cleanly into `main`, verify `cargo test --workspace` against live PG17, verify zero duplicate `sqlx` in `cargo tree -d`, commit clean Wave 1 baseline.
- **Wave 2 (Parallel Hydrogen Swarm — 5 isolated worktrees, `gemini-4-hydrogen`)**:
  - `H9`: `immich-api-auth`
  - `H10`: `immich-api-assets`
  - `H11`: `immich-api-sharing`
  - `H12`: `immich-api-discovery`
  - `H13`: `immich-api-ops`
- **Phase 3 (Neon + Opus 5.5 Final Audit)**:
  - Merge H9-H13, assemble `immich-server` binary & worker orchestrator, verify all 287 upstream Immich v3.4.2 routes + v2027 routes via automated OpenAPI route-coverage diff against `/tmp/immich-review/openapi.json`, run full `cargo test --workspace` + `cargo clippy --workspace` + live server smoke test against PG17 + pgvector 0.8.7, and run final Opus 5.5 review & fix pass.

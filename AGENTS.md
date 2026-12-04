# AGENTS.md

Guidance for AI coding agents and human contributors working in `immich-rs`.

---

## 1. Project Snapshot

- **What**: Experimental, ground-up Rust (Edition 2024) rewrite of the Immich backend on **Axum 0.8**, **SQLx 0.9**, and **PostgreSQL 17 + `pgvector >= 0.8`**, targeting Immich `v3.4.2` API parity (287 OpenAPI operations) plus 7 native roadmap capabilities (User Groups, Unified ReBAC Sharing, Resumable Chunked Uploads, Auto-Stacking, Smart Albums, Smart Memories, Reverse Geocoding v2).
- **Status**: **Not production ready.** Treat this as an active prototype/testbed. Never claim production readiness or remove disclaimers without resolving the gaps tracked in [`README.md`](README.md) and Section 6 below.
- **Explicitly Out of Scope**:
  - **iCloud Import** is intentionally descoped (enforced by test in `crates/immich-server/tests/e2e_server_tests.rs`).
  - **In-place legacy Immich DB migration** is out of scope (greenfield schema; legacy interop happens only via the read-only Strangler-Fig overlay in `crates/immich-server/src/overlay.rs` and `deploy/overlay/`).
- **Architecture Spec**: See [`PLAN.md`](PLAN.md) for the full schema, domain, and API design reference.

---

## 2. Workspace Architecture & Dependency Rules

Keep the 19-crate workspace strictly acyclic across 4 layers:

1. **Layer 0 — Foundation**
   - `immich-core`: Newtype IDs, enums, 172+ `Permission`s, 19 `QueueName`s, 67 `JobName`s, 63 Sync entity types, `Principal`, `ApiError`, `SearchFilter` AST, `TimeoutPolicy`, and object-safe `async_trait` port traits.
   - `immich-config`: `AppConfig` (env/YAML), `SystemConfigDto` (DB-persisted), `OverlayConfig`, storage template compiler.
   - `immich-db`: `Db`/`Tx` wrappers (with per-transaction timeouts), SQL migrations (`MIGRATOR`), advisory locks (`LockNamespace`), zero-broker `JobQueue`, `AssetScope` + `compile_search`, atomic `lock_assets`, `SyncChangelog`.
   - `immich-api-core`: `AppState` (wired via trait objects), `AuthUser`/`AdminUser`/`AuthOrSharedLink` extractors, `RateLimiters`, security/CSP/timeout/correlation middleware.
   - `immich-testkit`: `TestDb` (PG17 template-cloned isolated DB per test), `FakeClock`, `MemoryStorage`, `StubMlClient`, `StubGeoResolver`, locked-vault leak tests.
2. **Layer 1 — Domain Crates** (depend only on Layer 0; do **not** depend on API crates or `immich-server`)
   - `immich-storage`, `immich-media`, `immich-assets`, `immich-ai`, `immich-geo`, `immich-sharing`, `immich-workflow`, `immich-sync`
3. **Layer 2 — API Crates** (Axum + `utoipa` handlers; depend on Layer 0 + relevant Layer 1 crates)
   - `immich-api-auth`, `immich-api-assets`, `immich-api-sharing`, `immich-api-discovery`, `immich-api-ops`
4. **Layer 3 — Binary**
   - `immich-server` (`src/main.rs`, `src/lib.rs`, `src/workers.rs`, `src/overlay.rs`): Thin router/OpenAPI aggregator, CLI (`immich-rs`), `WorkerPool`, `CronScheduler`, and Strangler-Fig `LegacyMirror`.

### Dependency & Lint Hygiene

- **`unsafe_code = "deny"`** is enforced workspace-wide in root `Cargo.toml`. Never introduce `unsafe`.
- **Workspace-pinned dependencies**: Add shared crates in root `[workspace.dependencies]` and inherit with `{ workspace = true }`. Avoid introducing duplicate major versions of `sqlx`, `reqwest`, `axum`, or `tower` (`cargo tree -d`).
- **Formatting**: Follow `rustfmt.toml` (`edition = "2024"`, `max_width = 110`, `use_field_init_shorthand = true`, `use_try_shorthand = true`).
- **Runtime SQLx queries**: Use `sqlx::query` / `sqlx::query_as` / `sqlx::QueryBuilder` verified against live PostgreSQL 17 in tests rather than committing `.sqlx/` offline query caches.

---

## 3. Non-Negotiable Invariants

When editing code, preserve these core design invariants:

1. **Legacy v3.4.2 Wire Compatibility**
   - All 287 upstream operations in `tests/fixtures/upstream-routes-v3.4.2.json` must remain registered and pass `test_openapi_287_upstream_v3_4_2_and_2027_roadmap_parity`.
   - Legacy v3.4.2 endpoints and legacy sync entity types must **only** emit upstream v3.4.2 enum variants (e.g., `MemoryType` = `on_this_day | birthday`, `SharedLinkType` = `ALBUM | INDIVIDUAL`). Expose new 2027 variants only on v2027 endpoints or opt-in sync types.
2. **Locked Vault Isolation**
   - Locked assets must **never** leak through Search v2, Smart Albums, Smart Memories, Shared Links, Album covers, People/Faces, or Sync v2.
   - Route all asset search queries through `AssetScope` + `compile_search` in `immich-db`, and use `lock_assets` to atomically strip derived relations. Always re-run `immich-testkit` locked-vault tests after touching visibility, search, sharing, or sync code.
3. **Single Source of Truth for Sharing**
   - User and user-group sharing lives exclusively in `resource_grants` (exclusive-arc FKs + `CHECK (num_nonnulls(...) = 1)`).
   - `v_album_users`, `v_partners`, and `v_person_shares` are read-only projection views — never introduce dual-write legacy sharing tables.
   - Smart Albums must remain acyclic (no smart album referencing another smart album) and default to owner-only assets (`include_partner_assets = false`) when shared.
4. **Database & Migration Discipline**
   - Migrations live in `migrations/` and target PostgreSQL 17 + `pgvector >= 0.8`.
   - Any expression index must use schema-qualified `IMMUTABLE` SQL wrappers (e.g., `public.f_unaccent`, `public.ll_to_earth_public`) so `pg_dump`/`pg_restore` with an empty `search_path` succeeds.
   - Keep `sync_changelog` commit-order safe (`txid < pg_snapshot_xmin(pg_current_snapshot())`) and preserve `pg_trigger_depth()` guards on delete triggers.
5. **Security & Subprocess Safety**
   - Never bypass `AuthUser` / `require_permission` / `UnifiedAccessEvaluator` checks or `RateLimiters` on auth/PIN/shared-link endpoints.
   - External subprocesses (`ffmpeg`, `ffprobe`, `exiftool`, `pg_dump`) must enforce timeouts, kill-on-drop/timeout, and FFmpeg `-protocol_whitelist file` (rejecting unsafe demuxers like `hls`/`concat`).
   - Extism WASM plugins and outbound webhooks must retain memory/fuel/epoch limits and connect-time SSRF private/link-local/metadata IP blocking.
   - In overlay mode (`crates/immich-server/src/overlay.rs`), **never** write to the legacy Postgres database or mutate/delete files under `legacy_ro_mount`.

---

## 4. Build, Test, and Verification Commands

Integration tests require a reachable **PostgreSQL 17 + `pgvector`** instance (default URL: `postgres://immich:immich@127.0.0.1:55432/immich`, overridable via `TEST_DATABASE_URL`). `TestDb::new()` creates and migrates `immich_rs_test_template` once (serialized via advisory lock) and clones a fresh database per test.

```bash
# Start PG17 + pgvector for local testing
docker run -d --name immich-rs-pg \
  -e POSTGRES_USER=immich -e POSTGRES_PASSWORD=immich -e POSTGRES_DB=immich \
  -p 55432:5432 pgvector/pgvector:pg17

# Formatting & lints
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# Full workspace test suite (requires PG17 + pgvector)
cargo test --workspace

# Fast targeted tests
cargo test -p immich-server --test e2e_server_tests test_openapi_287_upstream_v3_4_2_and_2027_roadmap_parity
cargo test -p immich-testkit --test phase0_invariants
cargo test -p immich-server --test overlay_mirror_tests

# Check for duplicate core dependency trees
cargo tree -d
```

Always run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and relevant `cargo test` targets before finishing a change. If PostgreSQL 17 is unavailable in your environment, state clearly which tests could not be run.

---

## 5. Key Files & Entry Points

| Area | Path |
|---|---|
| Workspace manifest & pinned deps | `Cargo.toml` |
| SQL schema migrations (7 files) | `migrations/` |
| CLI entry point (`immich-rs`) | `crates/immich-server/src/main.rs` |
| Router, OpenAPI, `AppState` wiring | `crates/immich-server/src/lib.rs` |
| Background worker pool & cron | `crates/immich-server/src/workers.rs` |
| Strangler-Fig read-only mirror & auth bridge | `crates/immich-server/src/overlay.rs` |
| Search compiler & locked-vault logic | `crates/immich-db/src/search_compiler.rs`, `crates/immich-db/src/vault.rs` |
| Postgres job queue | `crates/immich-db/src/job_queue.rs` |
| Upstream v3.4.2 route parity fixture | `tests/fixtures/upstream-routes-v3.4.2.json` |
| Overlay Nginx/Docker Compose configs | `deploy/overlay/` |

---

## 6. Known Gaps & High-Value Work Areas

Before `immich-rs` can approach production readiness, the following areas need implementation or hardening:

1. **Worker video pipeline** (`crates/immich-server/src/workers.rs`): Wire real FFmpeg transcoding for `Job::EncodeVideo` (currently `Ok(())`), extract video thumbnails in `handle_thumbnails` (currently skips non-`IMAGE` assets), and implement remaining `JobName` cases in `handle_custom_job`.
2. **Real client E2E compatibility**: Test against official Immich Web, iOS, and Android clients (auth/session cookies, Sync v2 NDJSON payloads, Socket.IO 4 events, chunked uploads, HLS playback) and add regression tests for every wire discrepancy found.
3. **CORS & security hardening**: Replace `CorsLayer::new().allow_origin(Any)` in `crates/immich-server/src/lib.rs` with configurable origins; audit cookie flags (`Secure`, `SameSite`), OIDC PKCE/state handling, WebAuthn origins, and rate-limit key extraction behind reverse proxies (`X-Forwarded-For`).
4. **Media & metadata parity**: Validate RAW/HEIC/HEIF/HDR images, Motion Photos, Live Photos, XMP sidecars, and `exiftool` integration (including container image tooling in `Dockerfile`).
5. **Operational readiness**: Add OpenTelemetry metrics/tracing exports, connection/load/soak testing, graceful worker drain on `SIGTERM`, and backup/restore verification tests.

---

## 7. Git & Repo Conventions

- Keep commits clean, focused, and free of temporary files, credentials, or local machine paths.
- Never commit `.env` files, personal paths, or generated artifacts (`/target`, `/data`, `/uploads`).
- When modifying routes or DTOs, verify OpenAPI generation (`immich-rs openapi`) and the upstream route parity test still pass.

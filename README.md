<img src="assets/icon.svg" width="64" height="64" alt="immich-rs icon">

# immich-rs

An experimental, ground-up Rust implementation of the [Immich](https://github.com/immich-app/immich) photo and video management server, built on **Rust (Edition 2024)**, **Axum**, and **PostgreSQL 17 + `pgvector`**.

> **⚠️ WARNING: NOT PRODUCTION READY**
>
> **Do not run `immich-rs` as the primary home for irreplaceable photos or videos.**
>
> This repository is an early, experimental engineering prototype (~85k LOC across 19 crates). While the workspace compiles cleanly and includes an automated PostgreSQL 17 integration suite and OpenAPI route-coverage checks, it has **not** been battle-tested in production, has **not** undergone an independent security audit, and still has incomplete media/worker pipelines and unverified real-client edge cases. See [Why This Is Not Production Ready](#why-this-is-not-production-ready) before experimenting with it.

---

## What Is This Project?

`immich-rs` re-implements the Immich backend in Rust with two goals:

1. **API compatibility with Immich `v3.4.2`** — targeting all 287 upstream OpenAPI operations, 172 granular permissions, 19 job queues, NDJSON Sync v2, HLS video streaming, Extism WASM plugins, and Socket.IO 4 real-time events.
2. **Ground-up 2027 architecture** — designed natively around PostgreSQL 17 + `pgvector` without Redis/BullMQ, plus built-in support for 7 Immich roadmap capabilities:
   - **User Groups** (`/api/user-groups`)
   - **Unified ReBAC Sharing** (`/api/sharing/grants` backed by a single `resource_grants` table, with read-only SQL views for legacy `album_users` / `partners` / `person_shares`)
   - **Resumable Chunked Uploads** (IETF RUFH `/api/uploads` + optional TUS headers)
   - **Automatic Stacking** (`/api/stacks/auto-rules`, `/api/stacks/auto-run`)
   - **Smart Albums** (`/api/smart-albums`, versioned Search v2 filter AST + optional semantic queries)
   - **Smart Memories** (`/api/memories/smart/generate`)
   - **Reverse Geocoding v2** (`/api/geo/v2/*` using `rstar` + PostgreSQL `earthdistance`/`cube`)

*(iCloud import is explicitly out of scope and not implemented.)*

### Key Architectural Choices

- **Zero-Broker PostgreSQL Job Queue**: Replaces Redis/BullMQ with a Postgres `job_queue` table (`FOR UPDATE SKIP LOCKED`, lease fencing + heartbeats, coalesced `LISTEN`/`NOTIFY` with polling fallback, dedup/rerun coalescing, and per-queue advisory locks).
- **Embedding-Space-Keyed AI Storage**: LIST-partitioned dimensionless `halfvec` tables in PostgreSQL 17 + `pgvector >= 0.8` with per-partition expression HNSW indexes and Reciprocal Rank Fusion (RRF) hybrid search. Reuses the upstream `immich-machine-learning` HTTP service.
- **Single Access-Checked Search Compiler & Locked Vault**: One `AssetScope` + `compile_search` engine in `immich-db` backs Search v2, Smart Albums, Smart Memories, and Workflows, alongside an atomic `lock_assets` routine verified by locked-vault leak tests.
- **Commit-Order-Safe Sync v2**: `sync_changelog` uses `xid8` transaction visibility horizons (`txid < pg_snapshot_xmin(pg_current_snapshot())`) and trigger-captured tombstones so concurrent slow transactions are never skipped.
- **Strangler-Fig Overlay Mode** ([`deploy/overlay/README.md`](deploy/overlay/README.md)): Optional Nginx + read-only `LegacyMirror` + `LegacyAuthBridge` setup to trial `immich-rs` alongside an existing Immich deployment without writing to your legacy database or photo storage.

For the full architectural specification, see [`PLAN.md`](PLAN.md).

---

## Why This Is Not Production Ready

If you are considering running `immich-rs`, be aware of these current limitations and gaps:

1. **Incomplete Video & Background Job Pipelines**
   - `Job::EncodeVideo` in `crates/immich-server/src/workers.rs` is currently a **no-op** (`Ok(())`) — background video transcoding is not wired into the worker loop yet.
   - `WorkerPool::handle_thumbnails` currently skips non-`IMAGE` assets — video frame/thumbnail generation is not yet executed by workers.
   - Several upstream `JobName` variants in `WorkerPool::handle_custom_job` currently fall through as no-ops.
2. **Not End-to-End Tested With Official Clients**
   - Route coverage is verified automatically against the `v3.4.2` OpenAPI fixture (`tests/fixtures/upstream-routes-v3.4.2.json`), and integration tests run against live PostgreSQL 17 with stubbed ML/Geo clients (`immich-testkit`).
   - It has **not** been thoroughly verified against the real Immich Web UI, iOS app, Android app, or CLI across real-world libraries — expect subtle DTO serialization, Sync v2, WebAuthn, OIDC, or Socket.IO compatibility mismatches.
3. **Backend Only (No Bundled Web UI)**
   - `immich-rs` does not ship a web frontend. To use a web interface today, you must pair it with the upstream Immich web frontend (for example, via the read-only Strangler-Fig overlay in [`deploy/overlay/`](deploy/overlay/)).
4. **Media Format & Codec Coverage Gaps**
   - Image decoding relies primarily on the Rust `image` crate (`jpeg`, `png`, `webp`, `gif`, `bmp`, `tiff`, `avif`). Real-world camera RAW formats, HEIC/HEIF variants, HDR/color profiles, Live/Motion Photos, and diverse video codecs have not been validated at scale.
   - The runtime [`Dockerfile`](Dockerfile) installs `ffmpeg` and `postgresql-client`, but does **not** bundle `exiftool` or native RAW/HEIF decoders.
5. **Security & Operational Hardening Still Needed**
   - `build_router` currently applies a permissive CORS policy (`CorsLayer::new().allow_origin(Any).allow_methods(Any).allow_headers(Any)`), which should be locked down before any internet-facing deployment.
   - No independent security review, penetration test, load test, crash-recovery/chaos test, or long-running memory/connection soak test has been performed.
6. **Pre-1.0 Greenfield Schema & Breaking Changes**
   - `immich-rs` uses its own greenfield PostgreSQL 17 schema (7 migrations under [`migrations/`](migrations/)), not the upstream Immich database schema. In-place DB migration is out of scope, and schema/API breaking changes are expected while the project matures.

---

## Workspace Layout

The workspace consists of 19 acyclic crates with `unsafe_code = "deny"` enabled workspace-wide:

```text
crates/
├── Foundation
│   ├── immich-core           # Newtype IDs, 172+ Permissions, 19 Queues, 67 Jobs, 63 Sync types, Search AST, Ports
│   ├── immich-config         # Layered config (YAML / env / DB), Public/User/Admin scopes, storage templates
│   ├── immich-db             # Db/Tx timeouts, SQL migrations, advisory locks, JobQueue, compile_search, SyncChangelog
│   ├── immich-api-core       # AppState, Auth extractors, rate limiting, security/timeout middleware
│   └── immich-testkit        # PG17 template-cloned TestDb, FakeClock, MemoryStorage, StubMl, StubGeo, leak tests
│
├── Domain Services
│   ├── immich-storage        # LocalFS & S3 (object_store), RUFH/TUS chunked uploads, streaming ZIP, integrity, migrator
│   ├── immich-media          # Image decode/orient/resize, ThumbHash, pHash, EXIF/ExifTool, edits, FFmpeg/HLS, Live/Motion
│   ├── immich-assets         # Asset ingest/dedup/quota/trash, external libraries & watcher, timeline, auto-stacking
│   ├── immich-ai             # ML v2 HTTP client, embedding partitions, face clustering & merge ledger, OCR, VLM, RRF
│   ├── immich-geo            # Reverse Geocoding v2 (rstar + PG earthdistance/cube), dataset importers, map clustering
│   ├── immich-sharing        # Unified ReBAC evaluator, user groups, albums, smart albums, shared links, people, tags
│   ├── immich-workflow       # Extism WASM plugin runner (with SSRF guard), workflows, cron scheduler, SMTP notifications
│   └── immich-sync           # Sync v2 NDJSON streamer, Socket.IO 4 real-time hub, DB backup/restore & maintenance
│
├── HTTP API Routers (Axum + utoipa OpenAPI 3.1)
│   ├── immich-api-auth       # Auth, OAuth/OIDC, Passkeys, Sessions, API Keys, Users, User Groups, Sharing Grants
│   ├── immich-api-assets     # Assets, Media, RUFH/TUS Uploads, Edits, Stacks, Trash, Downloads, Timeline, Views
│   ├── immich-api-sharing    # Albums, Smart Albums, Activities, Shared Links, Partners, Cluster Groups, People, Tags
│   ├── immich-api-discovery  # Search v2 + Hybrid Smart Search, Map & Geo v2, Memories, Duplicates, Libraries, AI Spaces
│   └── immich-api-ops        # Workflows, Plugins, Queues, Jobs, Notifications, Server/Config, Backups, Sync v2, HLS
│
└── Binary
    └── immich-server         # CLI (`immich-rs`), router/OpenAPI assembler, WorkerPool, CronScheduler, LegacyMirror
```

---

## Building & Running Locally

### Prerequisites

- **Rust** (Edition 2024; [`Dockerfile`](Dockerfile) builds with Rust `1.90`)
- **PostgreSQL 17+** with **`pgvector >= 0.8`** (`pgvector/pgvector:pg17` works out of the box)
- **FFmpeg** (optional at compile time; required at runtime for video probing/HLS)

### Start a Local PostgreSQL 17 + `pgvector` Instance

```bash
docker run -d --name immich-rs-pg \
  -e POSTGRES_USER=immich \
  -e POSTGRES_PASSWORD=immich \
  -e POSTGRES_DB=immich \
  -p 55432:5432 \
  pgvector/pgvector:pg17
```

### Run Migrations & Start the Server

```bash
export DATABASE_URL="postgres://immich:immich@127.0.0.1:55432/immich"
export IMMICH_MEDIA_LOCATION="./data/library"

# Apply migrations
cargo run --bin immich-rs -- migrate

# Start HTTP API + Socket.IO 4 + embedded background worker pool on :2283
cargo run --bin immich-rs -- serve
```

Once running:
- Health check: `GET http://localhost:2283/healthz`
- OpenAPI spec: `GET http://localhost:2283/api/openapi.json`
- Swagger UI: `http://localhost:2283/api/docs`

### CLI Subcommands

```text
immich-rs serve            # Start HTTP + Socket.IO 4 server (and embedded worker pool if enabled)
immich-rs worker           # Run background job workers + cron scheduler only
immich-rs migrate          # Apply PostgreSQL 17 + pgvector migrations and exit
immich-rs geo-import       # Import GeoNames, OSM addresses, POIs, or Natural Earth datasets
immich-rs integrity-check  # Scan storage for missing/untracked files and optional checksum mismatches
immich-rs mirror [--once]  # Read-only mirror from an existing legacy Immich Postgres DB (overlay mode)
immich-rs openapi [--out]  # Export the generated OpenAPI 3.1 JSON specification
```

### Running Tests

Integration tests use `immich-testkit` to clone a migrated PostgreSQL 17 template database per test. With `pgvector/pgvector:pg17` running on port `55432` (or set `TEST_DATABASE_URL`):

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

### Trialing Safely With an Existing Immich Install (Read-Only Overlay)

If you want to experiment against a copy of an existing library without mutating legacy data, see [`deploy/overlay/README.md`](deploy/overlay/README.md). It mounts your existing `UPLOAD_LOCATION` strictly `:ro` and connects to your legacy Postgres database using a least-privilege read-only role. Even in overlay mode, treat this as experimental and keep verified backups.

---

## Contributing

See [`AGENTS.md`](AGENTS.md) for architecture conventions, security/correctness invariants, testing workflows, and high-priority areas where contributions are most valuable.

## License

Licensed under `AGPL-3.0-or-later` (see `Cargo.toml`).

# immich-rs Strangler-Fig Overlay Deployment

Layer `immich-rs` onto an existing Immich deployment behind a single Nginx endpoint (`:2283`) with zero writes to your legacy Immich database or storage disk until you promote.

## Traffic Split (`overlay.conf`)

| Traffic | Upstream | Why |
|---|---|---|
| `POST /api/assets`, `POST /api/assets/bulk-upload-check`, `DELETE /api/assets`, `POST /api/trash/*`, `POST/DELETE /api/users/profile-image` | **Legacy Immich** | Existing Immich remains sole writer for uploads & disk store |
| `POST /api/auth/{login,logout,admin-sign-up,change-password}`, `/api/oauth/*`, `/api/passkeys*`, `/api/sessions*`, `/api/api-keys*` | **Legacy Immich** | Single auth authority; mirrored + instant `<5ms` read-through via `LegacyAuthBridge` |
| `/api/albums*`, `/api/smart-albums*`, `/api/user-groups*`, `/api/sharing/*`, `/api/shared-links*`, `/api/partners*`, `/api/people*`, `/api/faces*`, `/api/cluster-groups*`, `/api/tags*`, `/api/stacks*`, `/api/memories*`, `/api/search/*`, `/api/map/*`, `/api/geo/*`, `/api/timeline/*`, `/api/view/*`, `/api/duplicates*`, `/api/ai/*`, `/api/workflows*`, `/api/plugins*`, `/api/notifications*`, `/api/download/*`, `/api/sync/*`, `/api/queues*`, `/api/jobs*`, `/api/server/*`, `/api/users*`, `GET/PUT /api/assets*`, `/api/assets/*/video/stream/*`, `/api/uploads*`, `/socket.io/` | **immich-rs** | Reads legacy disk `:ro`; writes thumbnails, vectors, albums, smart albums, groups, and sharing into isolated `immich-rs` Postgres + volume |
| `/` (Web SPA & static assets) | **Legacy Immich** | Existing Immich Web UI works unmodified on the single endpoint |

## Quick Start

1. **Create read-only Postgres role** on your existing Immich DB:
   ```bash
   psql -U postgres -d immich -f deploy/overlay/postgres/create-ro-user.sql
   ```
2. **Initialize active Nginx config & env**:
   ```bash
   cp deploy/overlay/.env.overlay.example deploy/overlay/.env.overlay
   # Edit deploy/overlay/.env.overlay with UPLOAD_LOCATION and DB passwords
   ./deploy/overlay/promote.sh --rollback
   ```
3. **Layer onto your existing Immich stack**:
   ```bash
   docker compose \
     -f /path/to/existing/immich/docker-compose.yml \
     -f deploy/overlay/docker-compose.overlay.yml \
     --env-file deploy/overlay/.env.overlay \
     up -d --build
   ```
4. **Verify routing headers**:
   - `curl -sI http://localhost:2283/api/server/ping` -> `X-Immich-Upstream: immich_rs_backend`, `X-Immich-Deploy-Mode: overlay`
   - `curl -s http://localhost:2283/healthz` -> `{"mode":"overlay","readonlyLegacyStorage":true,"status":"ok"}`
5. **Promote when ready (zero-downtime)** or **rollback instantly**:
   ```bash
   ./deploy/overlay/promote.sh            # final drain mirror + cut 100% /api/* to immich-rs
   ./deploy/overlay/promote.sh --rollback # instant revert back to overlay mode
   ```

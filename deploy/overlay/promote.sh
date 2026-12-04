#!/usr/bin/env bash
set -euo pipefail

# Zero-downtime Strangler-Fig promotion / rollback script for immich-rs overlay gateway.
# Usage:
#   ./promote.sh              # Drain final mirror sync & promote 100% of /api/* to immich-rs
#   ./promote.sh --rollback   # Instantly revert Nginx gateway back to overlay mode (uploads -> legacy)
#   ./promote.sh --status     # Check active gateway mode

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ACTIVE_DIR="${SCRIPT_DIR}/nginx/active"
ACTIVE_CONF="${ACTIVE_DIR}/routing.conf"
OVERLAY_CONF="${SCRIPT_DIR}/nginx/conf.d/overlay.conf"
PROMOTED_CONF="${SCRIPT_DIR}/nginx/conf.d/promoted.conf"
GATEWAY_CONTAINER="${IMMICH_GATEWAY_CONTAINER:-immich_overlay_gateway}"
RS_CONTAINER="${IMMICH_RS_CONTAINER:-immich_rs_server}"
CONTAINER_CLI="${CONTAINER_CLI:-docker}"

mkdir -p "${ACTIVE_DIR}"

mode="${1:-promote}"

case "${mode}" in
  --status)
    if [[ ! -f "${ACTIVE_CONF}" ]]; then
      echo "active routing.conf not initialized yet (run --rollback to initialize overlay mode)"
      exit 1
    fi
    if cmp -s "${ACTIVE_CONF}" "${PROMOTED_CONF}"; then
      echo "MODE: promoted (100% /api/* -> immich-rs)"
    elif cmp -s "${ACTIVE_CONF}" "${OVERLAY_CONF}"; then
      echo "MODE: overlay (uploads/auth -> legacy Immich, features/sharing/AI -> immich-rs)"
    else
      echo "MODE: custom"
    fi
    exit 0
    ;;

  --rollback)
    cp "${OVERLAY_CONF}" "${ACTIVE_CONF}.tmp"
    mv "${ACTIVE_CONF}.tmp" "${ACTIVE_CONF}"
    if "${CONTAINER_CLI}" ps --format '{{.Names}}' | grep -qx "${GATEWAY_CONTAINER}"; then
      "${CONTAINER_CLI}" exec "${GATEWAY_CONTAINER}" nginx -t
      "${CONTAINER_CLI}" exec "${GATEWAY_CONTAINER}" nginx -s reload
      echo "Rolled back ${GATEWAY_CONTAINER} to OVERLAY mode (zero-downtime reload complete)."
    else
      echo "Wrote overlay.conf to ${ACTIVE_CONF} (container ${GATEWAY_CONTAINER} not running)."
    fi
    exit 0
    ;;

  promote)
    if "${CONTAINER_CLI}" ps --format '{{.Names}}' | grep -qx "${RS_CONTAINER}"; then
      echo ">>> Running final read-only drain sync via ${RS_CONTAINER}..."
      "${CONTAINER_CLI}" exec "${RS_CONTAINER}" /usr/local/bin/immich-rs mirror --once
    else
      echo "WARNING: ${RS_CONTAINER} is not running; skipping live drain check."
    fi

    cp "${PROMOTED_CONF}" "${ACTIVE_CONF}.tmp"
    mv "${ACTIVE_CONF}.tmp" "${ACTIVE_CONF}"

    if "${CONTAINER_CLI}" ps --format '{{.Names}}' | grep -qx "${GATEWAY_CONTAINER}"; then
      "${CONTAINER_CLI}" exec "${GATEWAY_CONTAINER}" nginx -t
      "${CONTAINER_CLI}" exec "${GATEWAY_CONTAINER}" nginx -s reload
      echo "PROMOTED: ${GATEWAY_CONTAINER} now routes 100% of /api/* and /socket.io/ to immich-rs!"
      echo "Next step (when ready): remove IMMICH_LEGACY_DATABASE_URL to run immich-rs standalone."
    else
      echo "Wrote promoted.conf to ${ACTIVE_CONF} (container ${GATEWAY_CONTAINER} not running)."
    fi
    ;;

  *)
    echo "Usage: $0 [promote|--rollback|--status]" >&2
    exit 1
    ;;
esac

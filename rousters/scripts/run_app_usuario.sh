#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

USER_ID="${1:-1}"
COORDS_LIST="${2:-127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003}"

echo "[app] Iniciando AppUsuario $USER_ID (coordinadores: $COORDS_LIST)..."
echo "[app] --- Menú interactivo ---"
RUST_LOG=info ./target/release/app_usuario "$USER_ID" "$COORDS_LIST"

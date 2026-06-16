#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-$(ip route get 1 | awk '{print $7; exit}')}"
USER_ID="${1:-1}"
COORDS_LIST="${2:-${HOST}:9001,${HOST}:9002,${HOST}:9003}"

BIN="$(ls -t target/release/app_usuario target/debug/app_usuario 2>/dev/null | head -1)"
if [ -z "$BIN" ]; then
    echo "[app] No se encuentra el binario. Compilando en debug..."
    cargo build 2>&1
    BIN="target/debug/app_usuario"
fi

echo "[app] Iniciando AppUsuario $USER_ID (coordinadores: $COORDS_LIST)..."
echo "[app] --- Menú interactivo ---"
RUST_LOG=info "$BIN" "$USER_ID" "$COORDS_LIST"

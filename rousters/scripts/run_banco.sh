#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-127.0.0.1}"
BIND_ADDR="${1:-${HOST}:6000}"

BIN="$(ls -t target/release/procesador_pagos target/debug/procesador_pagos 2>/dev/null | head -1)"
if [ -z "$BIN" ]; then
    echo "[banco] No se encuentra el binario. Compilando en debug..."
    cargo build 2>&1
    BIN="target/debug/procesador_pagos"
fi

echo "[banco] Iniciando ProcesadorPagos en $BIND_ADDR..."
RUST_LOG=info "$BIN" "$BIND_ADDR"

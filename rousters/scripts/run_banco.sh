#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

BIND_ADDR="${1:-127.0.0.1:6000}"

echo "[banco] Iniciando ProcesadorPagos en $BIND_ADDR..."
RUST_LOG=info ./target/release/procesador_pagos "$BIND_ADDR"

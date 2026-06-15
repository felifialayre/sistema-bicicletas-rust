#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# Defaults
SLOTS="${1:-10}"
COORDS_LIST="${2:-127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003}"
BANCO_ADDR="${3:-127.0.0.1:6000}"
BASE_PORT="${4:-7001}"
COUNT="${5:-2}"

# Coordenadas por estación
declare -A ESTACION_COORDS=(
    [7001]="0.01 0.01"
    [7002]="0.02 0.02"
    [7003]="0.03 0.03"
    [7004]="0.04 0.04"
)

pids=()

cleanup() {
    echo ""
    echo "[estaciones] Deteniendo todas las estaciones..."
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[estaciones] Listo."
}
trap cleanup EXIT INT TERM

for i in $(seq 0 $((COUNT - 1))); do
    port=$((BASE_PORT + i))
    id=$((port - 7000))
    coords="${ESTACION_COORDS[$port]:-0.01 0.01}"
    # shellcheck disable=SC2086
    echo "[estaciones] Iniciando Estacion $id en 127.0.0.1:$port (coords $coords)..."
    RUST_LOG=info ./target/release/estacion "$id" "$SLOTS" "127.0.0.1:$port" $coords "$COORDS_LIST" "$BANCO_ADDR" &
    pids+=($!)
done

echo "[estaciones] $COUNT estaciones iniciadas. Esperando (Ctrl+C para salir)..."
wait

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-$(ip route get 1 | awk '{print $7; exit}')}"

# Defaults
SLOTS="${1:-10}"
COORDS_LIST="${2:-${HOST}:9001,${HOST}:9002,${HOST}:9003}"
BANCO_ADDR="${3:-${HOST}:6000}"
BASE_PORT="${4:-7001}"
COUNT="${5:-3}"

BIN="$(ls -t target/release/estacion target/debug/estacion 2>/dev/null | head -1)"
if [ -z "$BIN" ]; then
    echo "[estaciones] No se encuentra el binario. Compilando en debug..."
    cargo build 2>&1
    BIN="target/debug/estacion"
fi

# Coordenadas por estación
declare -A ESTACION_COORDS=(
    [7001]="0.01 0.01"
    [7002]="0.02 0.02"
    [7003]="0.03 0.03"
    [7004]="0.04 0.04"
)

terminal_args=()
for i in $(seq 0 $((COUNT - 1))); do
    port=$((BASE_PORT + i))
    id=$((port - 7000))
    coords="${ESTACION_COORDS[$port]:-0.01 0.01}"

    if [ ${#terminal_args[@]} -eq 0 ]; then
        terminal_args+=(--window)
    else
        terminal_args+=(--tab)
    fi
    terminal_args+=(-t "Estación $id" -e "bash -c 'cd \"$SCRIPT_DIR/..\" && RUST_LOG=info \"$BIN\" \"$id\" \"$SLOTS\" \"${HOST}:$port\" $coords \"$COORDS_LIST\" \"$BANCO_ADDR\"; exec bash'")
done

echo "[estaciones] Abriendo $COUNT estaciones en pestañas..."
gnome-terminal "${terminal_args[@]}"

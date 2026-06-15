#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

PAGOS_ADDR="127.0.0.1:6000"

NODOS_COORD=(9001 9002 9003)
ESTACIONES=(7001 7002)
SLOTS=10

# Coordenadas geográficas por estación (lat lng), cercanas entre sí (Buenos Aires).
declare -A ESTACION_COORDS=(
    [7001]="-34.6037 -58.3816"
    [7002]="-34.6090 -58.3700"
)

cleanup() {
    echo ""
    echo "Deteniendo procesos..."
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "Listo."
}
trap cleanup EXIT INT TERM

pids=()

info() {
    echo "[demo] $*"
}

info "Compilando..."
cargo build --release 2>&1

info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)

sleep 1

# Build vecinos list for each coordinator
# For 3 nodes, node 1 knows about 2 and 3, etc.
build_vecinos() {
    local my_port=$1
    local first=1
    for port in "${NODOS_COORD[@]}"; do
        if [ "$port" != "$my_port" ]; then
            # derive id from port: 9001 -> 1, 9002 -> 2, ...
            local id=$((port - 9000))
            if [ "$first" -eq 1 ]; then
                printf "%d:127.0.0.1:%d" "$id" "$port"
                first=0
            else
                printf ",%d:127.0.0.1:%d" "$id" "$port"
            fi
        fi
    done
}

for port in "${NODOS_COORD[@]}"; do
    id=$((port - 9000))
    vecinos=$(build_vecinos "$port")
    info "Iniciando NodoCoordinador $id en 127.0.0.1:$port..."
    RUST_LOG=info ./target/release/nodo_coordinador "$id" "127.0.0.1:$port" "$vecinos" &
    pids+=($!)
done

sleep 2

# Build coordinator address list for stations
COORD_LIST=""
first=1
for port in "${NODOS_COORD[@]}"; do
    if [ "$first" -eq 1 ]; then
        COORD_LIST="127.0.0.1:$port"
        first=0
    else
        COORD_LIST="$COORD_LIST,127.0.0.1:$port"
    fi
done

for port in "${ESTACIONES[@]}"; do
    id=$((port - 7000))
    coords="${ESTACION_COORDS[$port]}"
    info "Iniciando Estacion $id en 127.0.0.1:$port (coords $coords)..."
    # $coords sin comillas: se expande a dos argumentos (lat y lng).
    RUST_LOG=info ./target/release/estacion "$id" "$SLOTS" "127.0.0.1:$port" $coords "$COORD_LIST" "$PAGOS_ADDR" &
    pids+=($!)
done

sleep 2

COORD_LIST_APP=""
first=1
for port in "${NODOS_COORD[@]}"; do
    if [ "$first" -eq 1 ]; then
        COORD_LIST_APP="127.0.0.1:$port"
        first=0
    else
        COORD_LIST_APP="$COORD_LIST_APP,127.0.0.1:$port"
    fi
done

info "Iniciando AppUsuario 1..."
info "--- Menú interactivo ---"
# AppUsuario en foreground para que stdin funcione
RUST_LOG=info ./target/release/app_usuario 1 "$COORD_LIST_APP"

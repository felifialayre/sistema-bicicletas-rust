#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# Default: 3 coordinadores en localhost
BASE_PORT="${1:-9001}"
COUNT="${2:-3}"

pids=()

cleanup() {
    echo ""
    echo "[coordinadores] Deteniendo todos los nodos..."
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[coordinadores] Listo."
}
trap cleanup EXIT INT TERM

# Armar lista de todos los coordinadores (id:addr)
build_all() {
    local first=1
    for i in $(seq 0 $((COUNT - 1))); do
        local id=$((i + 1))
        local port=$((BASE_PORT + i))
        if [ "$first" -eq 1 ]; then
            printf "%d:127.0.0.1:%d" "$id" "$port"
            first=0
        else
            printf ",%d:127.0.0.1:%d" "$id" "$port"
        fi
    done
}

ALL_VECINOS=$(build_all)

for i in $(seq 0 $((COUNT - 1))); do
    id=$((i + 1))
    port=$((BASE_PORT + i))
    BIND="127.0.0.1:$port"

    # Vecinos = todos MENOS este
    vecinos=""
    first=1
    for j in $(seq 0 $((COUNT - 1))); do
        if [ "$j" -eq "$i" ]; then continue; fi
        vid=$((j + 1))
        vport=$((BASE_PORT + j))
        if [ "$first" -eq 1 ]; then
            vecinos=$(printf "%d:127.0.0.1:%d" "$vid" "$vport")
            first=0
        else
            vecinos=$(printf "%s,%d:127.0.0.1:%d" "$vecinos" "$vid" "$vport")
        fi
    done

    echo "[coordinadores] Iniciando NodoCoordinador $id en $BIND..."
    RUST_LOG=info ./target/release/nodo_coordinador "$id" "$BIND" "$vecinos" &
    pids+=($!)
done

echo "[coordinadores] $COUNT nodos coordinadores iniciados. Esperando (Ctrl+C para salir)..."
wait

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_BASE_PORT="${2:-9001}"
COORD_COUNT="${3:-3}"
EST_SLOTS="${4:-10}"
EST_BASE_PORT="${5:-7001}"
EST_COUNT="${6:-2}"
APP_USER_ID="${7:-1}"

# Armar lista de coordinadores
build_coord_list() {
    local first=1
    for i in $(seq 0 $((COORD_COUNT - 1))); do
        local port=$((COORD_BASE_PORT + i))
        if [ "$first" -eq 1 ]; then
            printf "127.0.0.1:%d" "$port"
            first=0
        else
            printf ",127.0.0.1:%d" "$port"
        fi
    done
}

COORD_LIST=$(build_coord_list)

pids=()

cleanup() {
    echo ""
    echo "[demo] Deteniendo procesos..."
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[demo] Listo."
}
trap cleanup EXIT INT TERM

info() { echo "[demo] $*"; }

info "Compilando..."
cargo build --release 2>&1

# 1. Banco
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)
sleep 1

# 2. Coordinadores
info "Iniciando $COORD_COUNT coordinadores desde puerto $COORD_BASE_PORT..."
for i in $(seq 0 $((COORD_COUNT - 1))); do
    id=$((i + 1))
    port=$((COORD_BASE_PORT + i))
    bind="127.0.0.1:$port"

    vecinos=""
    first=1
    for j in $(seq 0 $((COORD_COUNT - 1))); do
        [ "$j" -eq "$i" ] && continue
        vid=$((j + 1))
        vport=$((COORD_BASE_PORT + j))
        if [ "$first" -eq 1 ]; then
            vecinos=$(printf "%d:127.0.0.1:%d" "$vid" "$vport")
            first=0
        else
            vecinos=$(printf "%s,%d:127.0.0.1:%d" "$vecinos" "$vid" "$vport")
        fi
    done

    RUST_LOG=info ./target/release/nodo_coordinador "$id" "$bind" "$vecinos" &
    pids+=($!)
done
sleep 2

# 3. Estaciones
info "Iniciando $EST_COUNT estaciones desde puerto $EST_BASE_PORT..."
for i in $(seq 0 $((EST_COUNT - 1))); do
    port=$((EST_BASE_PORT + i))
    id=$((port - 7000))

    # Coordenadas por defecto
    case "$port" in
        7001) lat="0.01"; lng="0.01" ;;
        7002) lat="0.02"; lng="0.02" ;;
        7003) lat="0.03"; lng="0.03" ;;
        7004) lat="0.04"; lng="0.04" ;;
        *)    lat="0.01"; lng="0.01" ;;
    esac

    RUST_LOG=info ./target/release/estacion "$id" "$EST_SLOTS" "127.0.0.1:$port" "$lat" "$lng" "$COORD_LIST" "$PAGOS_ADDR" &
    pids+=($!)
done
sleep 2

# 4. AppUsuario (foreground)
info "Iniciando AppUsuario $APP_USER_ID..."
info "--- Menú interactivo ---"
RUST_LOG=info ./target/release/app_usuario "$APP_USER_ID" "$COORD_LIST"

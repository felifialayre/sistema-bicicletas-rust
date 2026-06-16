#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-$(ip route get 1 | awk '{print $7; exit}')}"

PAGOS_ADDR="${1:-${HOST}:6000}"
COORD_BASE_PORT="${2:-9001}"
COORD_COUNT="${3:-4}"
EST_SLOTS="${4:-10}"
EST_BASE_PORT="${5:-7001}"
EST_COUNT="${6:-3}"
APP_USER_ID="${7:-1}"

# Armar lista de coordinadores
build_coord_list() {
    local first=1
    for i in $(seq 0 $((COORD_COUNT - 1))); do
        local port=$((COORD_BASE_PORT + i))
        if [ "$first" -eq 1 ]; then
            printf "${HOST}:%d" "$port"
            first=0
        else
            printf ",${HOST}:%d" "$port"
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

# Buscar binarios, compilar si es necesario
ensure_bin() {
    local name="$1"
    local bin="$(ls -t "target/release/$name" "target/debug/$name" 2>/dev/null | head -1)"
    if [ -z "$bin" ]; then
        info "Compilando $name..."
        cargo build --bin "$name" 2>&1
        bin="target/debug/$name"
    fi
    echo "$bin"
}

BIN_PAGOS="$(ensure_bin procesador_pagos)"
BIN_COORD="$(ensure_bin nodo_coordinador)"
BIN_EST="$(ensure_bin estacion)"
BIN_APP="$(ensure_bin app_usuario)"

# 1. Banco
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
RUST_LOG=info "$BIN_PAGOS" "$PAGOS_ADDR" &
pids+=($!)
sleep 1

# 2. Coordinadores
info "Iniciando $COORD_COUNT coordinadores desde puerto $COORD_BASE_PORT..."
for i in $(seq 0 $((COORD_COUNT - 1))); do
    id=$((i + 1))
    port=$((COORD_BASE_PORT + i))
    bind="${HOST}:$port"

    vecinos=""
    first=1
    for j in $(seq 0 $((COORD_COUNT - 1))); do
        [ "$j" -eq "$i" ] && continue
        vid=$((j + 1))
        vport=$((COORD_BASE_PORT + j))
        if [ "$first" -eq 1 ]; then
            vecinos=$(printf "%d:%s:%d" "$vid" "$HOST" "$vport")
            first=0
        else
            vecinos=$(printf "%s,%d:%s:%d" "$vecinos" "$vid" "$HOST" "$vport")
        fi
    done

    RUST_LOG=info "$BIN_COORD" "$id" "$bind" "$vecinos" &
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

    RUST_LOG=info "$BIN_EST" "$id" "$EST_SLOTS" "${HOST}:$port" "$lat" "$lng" "$COORD_LIST" "$PAGOS_ADDR" &
    pids+=($!)
done
sleep 2

# 4. AppUsuario (foreground)
info "Iniciando AppUsuario $APP_USER_ID..."
info "--- Menú interactivo ---"
RUST_LOG=info "$BIN_APP" "$APP_USER_ID" "$COORD_LIST"

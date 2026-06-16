#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-$(ip route get 1 | awk '{print $7; exit}')}"

validar_slots() {
    if [ "$1" -lt 10 ] || [ "$1" -gt 20 ]; then
        echo "Error: la cantidad de slots debe estar entre 10 y 20 (recibido: $1)"
        exit 1
    fi
}

BIN="$(ls -t target/release/estacion target/debug/estacion 2>/dev/null | head -1)"
if [ -z "$BIN" ]; then
    echo "[estacion] No se encuentra el binario. Compilando en debug..."
    cargo build 2>&1
    BIN="target/debug/estacion"
fi

if [ $# -ge 5 ]; then
    # Modo no interactivo: recibe todo por argumentos
    ID="$1"
    validar_slots "$2"
    SLOTS="$2"
    BIND_ADDR="$3"
    LAT="$4"
    LNG="$5"
    COORDS_LIST="${6:-${HOST}:9001,${HOST}:9002,${HOST}:9003}"
    BANCO_ADDR="${7:-${HOST}:6000}"
else
    # Modo interactivo: preguntar todo
    echo "=== Configuracion interactiva de Estacion ==="
    echo ""

    read -r -p "ID de estacion: " ID
    while true; do
        read -r -p "Cantidad de slots (10-20): " SLOTS
        if [ "$SLOTS" -ge 10 ] && [ "$SLOTS" -le 20 ] 2>/dev/null; then
            break
        fi
        echo "Error: debe ingresar un numero entre 10 y 20."
    done
    read -r -p "Direccion TCP de escucha (ej: ${HOST}:7001): " BIND_ADDR
    read -r -p "Latitud (ej: 0.01): " LAT
    read -r -p "Longitud (ej: 0.01): " LNG
    COORDS_LIST="${HOST}:9001,${HOST}:9002,${HOST}:9003}"
    BANCO_ADDR="${HOST}:6000"
    echo ""
    echo "(Usando defaults: coordinadores=$COORDS_LIST, banco=$BANCO_ADDR)"
fi

echo "[estacion $ID] Iniciando Estacion $ID en $BIND_ADDR (coords: $LAT, $LNG, slots: $SLOTS)..."
echo "[estacion $ID] Menu interactivo disponible luego del inicio."
RUST_LOG=info "$BIN" "$ID" "$SLOTS" "$BIND_ADDR" "$LAT" "$LNG" "$COORDS_LIST" "$BANCO_ADDR"

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

validar_slots() {
    if [ "$1" -lt 10 ] || [ "$1" -gt 20 ]; then
        echo "Error: la cantidad de slots debe estar entre 10 y 20 (recibido: $1)"
        exit 1
    fi
}

if [ $# -ge 5 ]; then
    # Modo no interactivo: recibe todo por argumentos
    ID="$1"
    validar_slots "$2"
    SLOTS="$2"
    BIND_ADDR="$3"
    LAT="$4"
    LNG="$5"
    COORDS_LIST="${6:-127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003}"
    BANCO_ADDR="${7:-127.0.0.1:6000}"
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
    read -r -p "Direccion TCP de escucha (ej: 127.0.0.1:7001): " BIND_ADDR
    read -r -p "Latitud (ej: 0.01): " LAT
    read -r -p "Longitud (ej: 0.01): " LNG
    COORDS_LIST="127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003"
    BANCO_ADDR="127.0.0.1:6000"
    echo ""
    echo "(Usando defaults: coordinadores=$COORDS_LIST, banco=$BANCO_ADDR)"
fi

echo "[estacion $ID] Iniciando Estacion $ID en $BIND_ADDR (coords: $LAT, $LNG, slots: $SLOTS)..."
echo "[estacion $ID] Menu interactivo disponible luego del inicio."
RUST_LOG=info ./target/release/estacion "$ID" "$SLOTS" "$BIND_ADDR" "$LAT" "$LNG" "$COORDS_LIST" "$BANCO_ADDR"

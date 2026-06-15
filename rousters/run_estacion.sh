#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

if [ $# -ge 5 ]; then
    # Modo no interactivo: recibe todo por argumentos
    ID="$1"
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
    read -r -p "Cantidad de slots (ej: 10): " SLOTS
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

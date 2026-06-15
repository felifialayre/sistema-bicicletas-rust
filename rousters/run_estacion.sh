#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

if [ $# -lt 5 ]; then
    echo "Uso: $0 <id> <slots> <bind_addr> <lat> <lng> <coords_list> <banco_addr>"
    echo ""
    echo "  <id>           identificador de la estación (ej: 1)"
    echo "  <slots>        cantidad de slots (ej: 10)"
    echo "  <bind_addr>    dirección TCP (ej: 127.0.0.1:7001)"
    echo "  <lat>          latitud (ej: -34.6037)"
    echo "  <lng>          longitud (ej: -58.3816)"
    echo "  <coords_list>  lista de coordinadores separada por comas (ej: \"127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003\")"
    echo "  <banco_addr>   dirección del ProcesadorPagos (ej: 127.0.0.1:6000)"
    echo ""
    echo "Ejemplo:"
    echo "  $0 1 10 127.0.0.1:7001 -34.6037 -58.3816 \"127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003\" 127.0.0.1:6000"
    exit 1
fi

ID="$1"
SLOTS="$2"
BIND_ADDR="$3"
LAT="$4"
LNG="$5"
COORDS_LIST="$6"
BANCO_ADDR="${7:-127.0.0.1:6000}"

echo "[estacion $ID] Iniciando Estacion $ID en $BIND_ADDR (coords: $LAT, $LNG, slots: $SLOTS)..."
RUST_LOG=info ./target/release/estacion "$ID" "$SLOTS" "$BIND_ADDR" "$LAT" "$LNG" "$COORDS_LIST" "$BANCO_ADDR"

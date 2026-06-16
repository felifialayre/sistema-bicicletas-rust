#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

if [ $# -lt 3 ]; then
    echo "Uso: $0 <id> <bind_addr> <vecinos>"
    echo ""
    echo "  <id>         identificador del nodo (ej: 1)"
    echo "  <bind_addr>  dirección TCP de escucha (ej: 127.0.0.1:9001)"
    echo "  <vecinos>    lista id:addr separada por comas (ej: \"2:127.0.0.1:9002,3:127.0.0.1:9003\")"
    echo ""
    echo "Ejemplos:"
    echo "  $0 1 127.0.0.1:9001 \"2:127.0.0.1:9002,3:127.0.0.1:9003\""
    echo "  $0 2 192.168.1.2:9001 \"1:192.168.1.1:9001,3:192.168.1.3:9001\""
    exit 1
fi

ID="$1"
BIND_ADDR="$2"
VECINOS="$3"

echo "[coord $ID] Iniciando NodoCoordinador $ID en $BIND_ADDR (vecinos: $VECINOS)..."
RUST_LOG=info ./target/release/nodo_coordinador "$ID" "$BIND_ADDR" "$VECINOS"

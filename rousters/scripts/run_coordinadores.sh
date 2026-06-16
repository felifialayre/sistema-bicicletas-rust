#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

HOST="${HOST:-$(ip route get 1 | awk '{print $7; exit}')}"

# Default: 3 coordinadores en localhost
BASE_PORT="${1:-9001}"
COUNT="${2:-4}"

BIN="$(ls -t target/release/nodo_coordinador target/debug/nodo_coordinador 2>/dev/null | head -1)"
if [ -z "$BIN" ]; then
    echo "[coordinadores] No se encuentra el binario. Compilando en debug..."
    cargo build 2>&1
    BIN="target/debug/nodo_coordinador"
fi

terminal_args=()
for i in $(seq 0 $((COUNT - 1))); do
    id=$((i + 1))
    port=$((BASE_PORT + i))
    BIND="${HOST}:${port}"

    # Vecinos = todos MENOS este
    vecinos=""
    first=1
    for j in $(seq 0 $((COUNT - 1))); do
        if [ "$j" -eq "$i" ]; then continue; fi
        vid=$((j + 1))
        vport=$((BASE_PORT + j))
        if [ "$first" -eq 1 ]; then
            vecinos=$(printf "%d:%s:%d" "$vid" "$HOST" "$vport")
            first=0
        else
            vecinos=$(printf "%s,%d:%s:%d" "$vecinos" "$vid" "$HOST" "$vport")
        fi
    done

    if [ ${#terminal_args[@]} -eq 0 ]; then
        terminal_args+=(--window)
    else
        terminal_args+=(--tab)
    fi
    terminal_args+=(-t "Coordinador $id" -- bash -c 'cd "'"$SCRIPT_DIR"'/.." && RUST_LOG=info "'"$BIN"'" "'"$id"'" "'"$BIND"'" "'"$vecinos"'"; exec bash')
done

echo "[coordinadores] Abriendo $COUNT coordinadores en pestañas..."
gnome-terminal "${terminal_args[@]}"

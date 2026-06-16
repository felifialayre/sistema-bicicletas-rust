#!/usr/bin/env bash
# Test automatizado — Caso borde: Dos usuarios alquilan la misma bici simultáneamente
#
# 1. Compila en release.
# 2. Levanta banco, coordinador y estación.
# 3. Envía DOS SolicitarAlquiler para el MISMO slot en paralelo.
# 4. Verifica que solo UN alquiler se registre en el log del coordinador.
# 5. Verifica que exactamente UN usuario reciba éxito y el OTRO reciba error.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_PORT="${2:-9001}"
EST_ID="${3:-1}"
EST_SLOTS="${4:-10}"
EST_PORT="${5:-7001}"
SLOT_ID="${6:-0}"

pids=()
ok=0
fail=0

cleanup() {
    local ec=$?
    echo ""
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    rm -f log_coordinador_1.jsonl log_estacion_*.jsonl log_banco_*.jsonl \
          /tmp/resp_alquiler_*.txt
    echo "═══════════════════════════════════════════"
    echo "  RESULTADO: ${ok} pasaron, ${fail} fallaron"
    echo "═══════════════════════════════════════════"
    exit $ec
}
trap cleanup EXIT INT TERM

info()  { echo "[test] $*"; }
pass()  { echo "[test] ✓ $*"; ok=$((ok+1)); }
fail()  { echo "[test] ✗ $*"; fail=$((fail+1)); }

enviar_tcp_leer() {
    local host="$1" port="$2" tipo="$3" contenido="$4" outfile="$5"
    if command -v nc &>/dev/null; then
        printf "%s\t%s\n" "$tipo" "$contenido" | nc -w 4 "$host" "$port" > "$outfile" 2>/dev/null &
    elif command -v python3 &>/dev/null; then
        python3 -c "
import socket, sys
s = socket.socket()
s.settimeout(4)
s.connect(('$host', $port))
s.sendall(b'$tipo\t$contenido\n')
data = b''
try:
    while True:
        chunk = s.recv(4096)
        if not chunk: break
        data += chunk
except: pass
with open('$outfile', 'w') as f:
    f.write(data.decode('utf-8', errors='replace'))
s.close()
" 2>/dev/null &
    else
        info "ADVERTENCIA: ni nc ni python3, no se puede enviar TCP"
        return 1
    fi
}

# ── 1. Compilar ────────────────────────────────────────────────
info "Compilando release..."
cargo build --release 2>&1
pass "Compilación exitosa"

# ── 2. Banco ──────────────────────────────────────────────────
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
rm -f log_banco_*.jsonl
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)
sleep 1

# ── 3. Coordinador ────────────────────────────────────────────
info "Iniciando NodoCoordinador 1 en 127.0.0.1:$COORD_PORT..."
RUST_LOG=info ./target/release/nodo_coordinador 1 "127.0.0.1:$COORD_PORT" "" &
pids+=($!)
sleep 2

# ── 4. Estación ───────────────────────────────────────────────
COORD_LIST="127.0.0.1:$COORD_PORT"
info "Iniciando Estación $EST_ID en 127.0.0.1:$EST_PORT..."
RUST_LOG=info ./target/release/estacion "$EST_ID" "$EST_SLOTS" "127.0.0.1:$EST_PORT" \
    "0.01" "0.01" "$COORD_LIST" "$PAGOS_ADDR" &
pids+=($!)
sleep 4

# ── 5. DOS ALQUILERES EN PARALELO para el MISMO slot ──────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Enviando DOS SolicitarAlquiler SIMULTÁNEOS para slot $SLOT_ID (bici $BICI_ID)..."
info "  Exactamente 1 éxito, 1 error (orden no garantizado)"

enviar_tcp_leer "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":1,\"slot_id\":$SLOT_ID}" "/tmp/resp_alquiler_A.txt"

enviar_tcp_leer "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":2,\"slot_id\":$SLOT_ID}" "/tmp/resp_alquiler_B.txt"

# Esperar a que ambos terminen
info "Esperando a que ambas conexiones TCP finalicen..."
sleep 6

# ── 6. Verificar respuestas ───────────────────────────────────
echo ""
info "=== Respuestas de los alquileres ==="
if [ -f /tmp/resp_alquiler_A.txt ]; then
    RESP_A=$(cat /tmp/resp_alquiler_A.txt)
    info "  Usuario A: $RESP_A"
else
    RESP_A=""
    info "  Usuario A: (sin respuesta)"
fi
if [ -f /tmp/resp_alquiler_B.txt ]; then
    RESP_B=$(cat /tmp/resp_alquiler_B.txt)
    info "  Usuario B: $RESP_B"
else
    RESP_B=""
    info "  Usuario B: (sin respuesta)"
fi

# Verificar que exactamente UNO de los dos usuarios alquiló la bici
# (el orden no está garantizado — depende de TCP)
A_OK=$(echo "$RESP_A" | grep -c '"exito":true' 2>/dev/null || echo 0)
B_OK=$(echo "$RESP_B" | grep -c '"exito":true' 2>/dev/null || echo 0)
A_FAIL=$(echo "$RESP_A" | grep -c '"exito":false' 2>/dev/null || echo 0)
B_FAIL=$(echo "$RESP_B" | grep -c '"exito":false' 2>/dev/null || echo 0)

if [ "$A_OK" -eq 1 ] && [ "$B_FAIL" -eq 1 ]; then
    pass "Usuario A alquiló, B fue rechazado (A llegó primero)"
elif [ "$B_OK" -eq 1 ] && [ "$A_FAIL" -eq 1 ]; then
    pass "Usuario B alquiló, A fue rechazado (B llegó primero)"
else
    fail "Se esperaba 1 éxito y 1 rechazo, pero se obtuvo: A='$RESP_A' B='$RESP_B'"
fi

# ── 7. Verificar log del coordinador ──────────────────────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG"
else
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -eq 1 ]; then
        pass " exactamente 1 Alquiler en log del coordinador (solo el de A)"
    else
        fail "Se esperaba 1 Alquiler en el log, se encontraron $ALQUILERES"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Borde — Resumen"
echo "═══════════════════════════════════════════"
echo "  Usuario A y B intentan alquilar bici $BICI_ID (slot $SLOT_ID)"
echo "  1 alquiler exitoso (quien llegó primero), 1 rechazado"
echo "  Log coordinador: $ALQUILERES entrada(s) de Alquiler"
echo "═══════════════════════════════════════════"

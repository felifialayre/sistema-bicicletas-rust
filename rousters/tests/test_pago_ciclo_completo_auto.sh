#!/usr/bin/env bash
# Test automatizado — Caso feliz: Ciclo de pago completo
#
# 1. Compila en release.
# 2. Levanta banco (con log capturado), coordinador y estación.
# 3. Simula un alquiler → el banco pre-autoriza.
# 4. Simula una devolución → el banco cobra.
# 5. Verifica que el banco haya recibido ambas operaciones.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_PORT="${2:-9001}"
EST_ID="${3:-1}"
EST_SLOTS="${4:-10}"
EST_PORT="${5:-7001}"
USER_ID="${6:-1}"
SLOT_ID="${7:-0}"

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
    rm -f log_coordinador_1.jsonl log_estacion_*.jsonl log_banco.txt
    echo "═══════════════════════════════════════════"
    echo "  RESULTADO: ${ok} pasaron, ${fail} fallaron"
    echo "═══════════════════════════════════════════"
    exit $ec
}
trap cleanup EXIT INT TERM

info()  { echo "[test] $*"; }
pass()  { echo "[test] ✓ $*"; ok=$((ok+1)); }
fail()  { echo "[test] ✗ $*"; fail=$((fail+1)); }

enviar_tcp() {
    local host="$1" port="$2" tipo="$3" contenido="$4"
    if command -v nc &>/dev/null; then
        printf "%s\t%s\n" "$tipo" "$contenido" | nc -w 2 "$host" "$port" 2>/dev/null || true
    elif command -v python3 &>/dev/null; then
        python3 -c "
import socket
s = socket.socket()
s.settimeout(2)
s.connect(('$host', $port))
s.sendall(b'$tipo\t$contenido\n')
s.close()
" 2>/dev/null || true
    else
        info "ADVERTENCIA: ni nc ni python3, no se puede enviar TCP"
        return 1
    fi
}

# ── 1. Compilar ────────────────────────────────────────────────
info "Compilando release..."
cargo build --release 2>&1
pass "Compilación exitosa"

# ── 2. Banco (stderr capturado) ────────────────────────────────
info "Iniciando ProcesadorPagos en $PAGOS_ADDR (log → log_banco.txt)..."
rm -f log_banco.txt
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" 2>log_banco.txt &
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

# ── 5. Alquiler ───────────────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Alquilando bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
sleep 6

# ── 6. Devolución ─────────────────────────────────────────────
info "Devolviendo bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarDevolucion" \
    "{\"usuario_id\":$USER_ID,\"bici_id\":$BICI_ID,\"slot_id\":$SLOT_ID}"
sleep 6

# ── 7. Verificar log del banco ────────────────────────────────
BANCO_LOG="log_banco.txt"
echo ""
info "=== Log del banco ==="
cat "$BANCO_LOG"
echo ""

PREAUTS=$(grep -c "preautorizada" "$BANCO_LOG" 2>/dev/null || true)
COBROS=$(grep -c "cobrada" "$BANCO_LOG" 2>/dev/null || true)

if [ "$PREAUTS" -ge 1 ]; then
    pass "Banco: preautorización recibida ($PREAUTS vez/veces)"
else
    fail "Banco: no se recibió preautorización"
fi

if [ "$COBROS" -ge 1 ]; then
    pass "Banco: cobro recibido ($COBROS vez/veces)"
else
    fail "Banco: no se recibió cobro"
fi

# ── 8. Verificar log del coordinador ──────────────────────────
COORD_LOG="log_coordinador_1.jsonl"
if [ -f "$COORD_LOG" ]; then
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || true)
    DEVOLUCIONES=$(grep -c '"tipo":"Devolucion"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler registrado en coordinador ($ALQUILERES entrada(s))"
    fi
    if [ "$DEVOLUCIONES" -ge 1 ]; then
        pass "Devolucion registrada en coordinador ($DEVOLUCIONES entrada(s))"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Feliz — Resumen"
echo "═══════════════════════════════════════════"
echo "  Bicicleta:          $BICI_ID"
echo "  Usuario:            $USER_ID"
echo "  Preautorizaciones:  ${PREAUTS}"
echo "  Cobros:             ${COBROS}"
echo "═══════════════════════════════════════════"

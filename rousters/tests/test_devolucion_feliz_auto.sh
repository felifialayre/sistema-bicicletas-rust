#!/usr/bin/env bash
# Test automatizado — Caso feliz: Devolución de bicicleta
#
# 1. Compila en release.
# 2. Levanta banco, coordinador y estación.
# 3. Simula un alquiler (para tener un préstamo activo).
# 4. Simula una devolución de la misma bicicleta.
# 5. Verifica que ambas operaciones estén en el log del coordinador.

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
    rm -f log_coordinador_1.jsonl log_estacion_*.jsonl log_banco_*.jsonl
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

# ── 5. ALQUILER ───────────────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "FASE A — Alquilando bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
info "Esperando 6s a que se complete el flujo de alquiler..."
sleep 6

# ── 6. DEVOLUCIÓN ─────────────────────────────────────────────
info "FASE B — Devolviendo bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarDevolucion" \
    "{\"usuario_id\":$USER_ID,\"bici_id\":$BICI_ID,\"slot_id\":$SLOT_ID}"
info "Esperando 6s a que se complete el flujo de devolución..."
sleep 6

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
    DEVOLUCIONES=$(grep -c '"tipo":"Devolucion"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler encontrado en log del coordinador ($ALQUILERES entrada(s))"
    else
        fail "No se encontró Alquiler en log del coordinador"
    fi

    if [ "$DEVOLUCIONES" -ge 1 ]; then
        pass "Devolucion encontrado en log del coordinador ($DEVOLUCIONES entrada(s))"
    else
        fail "No se encontró Devolucion en log del coordinador"
    fi

    # Verificar campos de la devolución
    ENTRADA_DEV=$(grep '"tipo":"Devolucion"' "$COORD_LOG" | head -1)
    if echo "$ENTRADA_DEV" | grep -q "\"bici_id\":$BICI_ID"; then
        pass "bici_id=$BICI_ID coincide en entrada Devolucion"
    else
        fail "bici_id=$BICI_ID no encontrado en entrada Devolucion"
    fi
    if echo "$ENTRADA_DEV" | grep -q "\"usuario_id\":$USER_ID"; then
        pass "usuario_id=$USER_ID coincide en entrada Devolucion"
    else
        fail "usuario_id=$USER_ID no encontrado en entrada Devolucion"
    fi
    if echo "$ENTRADA_DEV" | grep -q "\"estacion_id\":$EST_ID"; then
        pass "estacion_id=$EST_ID coincide en entrada Devolucion"
    else
        fail "estacion_id=$EST_ID no encontrado en entrada Devolucion"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Feliz — Resumen"
echo "═══════════════════════════════════════════"
echo "  Bicicleta:         $BICI_ID"
echo "  Usuario:           $USER_ID"
echo "  Slot:              $SLOT_ID"
echo "  Estación:          $EST_ID"
echo "  Alquiler:          ${ALQUILERES:-0} entrada(s)"
echo "  Devolución:        ${DEVOLUCIONES:-0} entrada(s)"
echo "═══════════════════════════════════════════"

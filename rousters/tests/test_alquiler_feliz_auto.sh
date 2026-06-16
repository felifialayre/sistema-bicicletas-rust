#!/usr/bin/env bash
# Test automatizado — Caso feliz: Alquiler de bicicleta
#
# 1. Compila en release.
# 2. Levanta banco, coordinador y estación.
# 3. Simula un alquiler vía TCP (SolicitarAlquiler).
# 4. Verifica que la operación se registre en el log global del coordinador.
# 5. Restaura los archivos originales.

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
# Esperar a que la estación se registre con el coordinador
sleep 4

# ── 5. Alquiler ───────────────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Enviando SolicitarAlquiler (usuario=$USER_ID slot=$SLOT_ID, bici esperada=$BICI_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"

# Esperar a que fluya toda la cadena asincrónica:
#   SolicitarAlquiler → RespuestaOperacion (inmediato)
#   → SolicitarAlquilerCompleto → PreautorizarPago → RespuestaPago
#   → PedirLockLog → RespuestaLockLog → LiberarLockLog → LockLiberado
info "Esperando 6s a que se complete el flujo asincrónico..."
sleep 6

# ── 6. Verificar log del coordinador ──────────────────────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG"
else
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c "Alquiler" "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler encontrado en log del coordinador ($ALQUILERES entrada(s))"
    else
        fail "No se encontró Alquiler en log del coordinador"
    fi

    # Verificar que la entrada de Alquiler tenga los campos esperados
    ENTRADA=$(grep "Alquiler" "$COORD_LOG" | head -1)
    if echo "$ENTRADA" | grep -q "\"bici_id\":$BICI_ID"; then
        pass "bici_id=$BICI_ID coincide en la entrada del log"
    else
        fail "bici_id esperado $BICI_ID no encontrado en la entrada"
    fi
    if echo "$ENTRADA" | grep -q "\"usuario_id\":$USER_ID"; then
        pass "usuario_id=$USER_ID coincide en la entrada del log"
    else
        fail "usuario_id esperado $USER_ID no encontrado en la entrada"
    fi
    if echo "$ENTRADA" | grep -q "\"estacion_id\":$EST_ID"; then
        pass "estacion_id=$EST_ID coincide en la entrada del log"
    else
        fail "estacion_id esperado $EST_ID no encontrado en la entrada"
    fi
fi

# ── 7. Verificar log local de estación ─────────────────────────
EST_LOG="log_estacion_${EST_ID}.jsonl"
if [ -f "$EST_LOG" ]; then
    info "=== Log local de estación ==="
    cat "$EST_LOG"
    echo ""
    ENTRIAS=$(wc -l < "$EST_LOG")
    pass "Log local de estación presente ($ENTRIAS línea(s))"
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Feliz — Resumen"
echo "═══════════════════════════════════════════"
echo "  Bicicleta alquilada: $BICI_ID"
echo "  Usuario:             $USER_ID"
echo "  Slot:                $SLOT_ID"
echo "  Estación:            $EST_ID"
echo "═══════════════════════════════════════════"

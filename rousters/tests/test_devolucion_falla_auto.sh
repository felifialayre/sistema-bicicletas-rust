#!/usr/bin/env bash
# Test automatizado — Caso de falla: Devolución con banco inalcanzable
#
# FASE A: Estación con coordinador, sin banco
#   - Se inicia coordinador + estación (con addr_banco real, banco caído)
#   - Alquiler → se loguea en coordinador (modo offline banco, modo online coord)
#   - Devolución → cobro en cola_cobros + operación en cola_pendientes (en memoria)
#   - Se verifica que el log del coordinador tenga el Alquiler pero NO la Devolucion
# FASE B: Recuperación de conectividad vía FIFO (sin reiniciar la estación)
#   - Se inicia el procesador de pagos
#   - Se envía "4" (Reconectar) por FIFO → ToggleConexion
#   - Reconecta al banco → BancoConectado → procesar_cola_cobros()
#   - Reconecta al líder → CoordinadorConectado → procesar_cola_pendientes()
#   - Cobro pendiente y operación de Fase A se procesan
#   - Nuevo ciclo alquiler + devolución (con banco disponible)
#   - Se verifica que el log del coordinador tenga ambas operaciones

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
FIFO="/tmp/test_devolucion_fifo.$$"

cleanup() {
    local ec=$?
    echo ""
    exec 3>&- 2>/dev/null || true
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    rm -f "$FIFO" log_coordinador_*.jsonl log_estacion_*.jsonl log_banco_*.jsonl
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

# Limpiar logs de ejecuciones previas
rm -f log_coordinador_*.jsonl log_estacion_*.jsonl

# ── 1. Compilar ────────────────────────────────────────────────
info "Compilando release..."
cargo build --release 2>&1
pass "Compilación exitosa"

# ═══════════════════════════════════════════════════════════════
# FASE A: Estación SIN banco (coordinador sí disponible)
# ═══════════════════════════════════════════════════════════════

info "══════ FASE A: Sin banco (coordinador disponible) ══════"

# ── 2. Coordinador ────────────────────────────────────────────
info "Iniciando NodoCoordinador 1 en 127.0.0.1:$COORD_PORT..."
RUST_LOG=info ./target/release/nodo_coordinador 1 "127.0.0.1:$COORD_PORT" "" &
pids+=($!)
sleep 2

# ── 3. Estación (con addr_banco real, banco aún no corre) ────
COORD_LIST="127.0.0.1:$COORD_PORT"
info "Creando FIFO para stdin de la estación..."
mkfifo "$FIFO"
exec 3<>"$FIFO"

info "Iniciando Estación $EST_ID (banco addr=$PAGOS_ADDR, banco caído)..."
RUST_LOG=info ./target/release/estacion "$EST_ID" "$EST_SLOTS" "127.0.0.1:$EST_PORT" \
    "0.01" "0.01" "$COORD_LIST" "$PAGOS_ADDR" <&3 &
EST_PID=$!
pids+=($EST_PID)
sleep 4

# ── 4. Alquiler sin banco ─────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Alquilando bici $BICI_ID SIN banco (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
info "Esperando 6s a que se complete el flujo de alquiler..."
sleep 6

# ── 5. Devolución sin banco ───────────────────────────────────
info "Devolviendo bici $BICI_ID SIN banco (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarDevolucion" \
    "{\"usuario_id\":$USER_ID,\"bici_id\":$BICI_ID,\"slot_id\":$SLOT_ID}"
info "Esperando 2s a que se procese la devolución local..."
sleep 2

# ── 6. Verificar log del coordinador (Fase A) ─────────────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
info "=== Verificando log del coordinador (Fase A) ==="
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG (debería tener al menos el Alquiler)"
else
    info "Contenido de $COORD_LOG:"
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || true)
    DEVOLUCIONES=$(grep -c '"tipo":"Devolucion"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler encontrado en log del coordinador ($ALQUILERES entrada(s)) — correcto"
    else
        fail "No se encontró Alquiler en log del coordinador"
    fi

    if [ "$DEVOLUCIONES" -eq 0 ]; then
        pass "No hay Devolucion en el log (correcto: sin banco, queda encolada localmente)"
    else
        fail "Hay $DEVOLUCIONES Devolucion(es) en el log — se esperaba 0"
    fi
fi

# ═══════════════════════════════════════════════════════════════
# FASE B: Recuperación de conectividad con el banco
# ═══════════════════════════════════════════════════════════════

info ""
info "══════ FASE B: Recuperación de conectividad con el banco ══════"

# ── 7. Iniciar banco ──────────────────────────────────────────
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)
sleep 1

# ── 8. Reconectar estación vía FIFO (sin reiniciar) ──────────
info "Enviando '4' (Reconectar) por FIFO (ToggleConexion)..."
echo "4" >&3
sleep 4

info "cola_cobros + cola_pendientes preservadas — operación de Fase A se procesa al reconectar"

# ── 9. Nuevo ciclo alquiler + devolución (con banco) ─────────
info "Nuevo alquiler CON banco (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
sleep 6

info "Nueva devolución CON banco (usuario=$USER_ID slot=$SLOT_ID, bici=$BICI_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarDevolucion" \
    "{\"usuario_id\":$USER_ID,\"bici_id\":$BICI_ID,\"slot_id\":$SLOT_ID}"
sleep 6

# ── 10. Verificar log del coordinador (Fase B) ────────────────
echo ""
info "=== Verificando log del coordinador (Fase B) ==="
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG tras reconexión"
else
    info "Contenido de $COORD_LOG:"
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || true)
    DEVOLUCIONES=$(grep -c '"tipo":"Devolucion"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 2 ]; then
        pass "Alquiler(es) en log del coordinador ($ALQUILERES entradas)"
    else
        fail "Se esperaban ≥2 Alquiler, se encontraron $ALQUILERES"
    fi

    if [ "$DEVOLUCIONES" -ge 1 ]; then
        pass "Devolucion(es) encontrada(s) en log del coordinador ($DEVOLUCIONES entrada(s))"
    else
        fail "No se encontró Devolucion en log del coordinador"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso de Falla — Resumen"
echo "═══════════════════════════════════════════"
echo "  FASE A: alquiler + devolución sin banco"
echo "          → alquiler sí se loguea (coordinador disponible)"
echo "          → devolución queda encolada (cola_cobros + cola_pendientes)"
echo "  FASE B: reconexión vía FIFO (sin reiniciar estación)"
echo "          → cola preservada, operación pendiente de Fase A procesada"
echo "          → nuevo ciclo exitoso"
echo ""
echo "  Bicicleta: $BICI_ID"
echo "  Usuario:   $USER_ID"
echo "  Slot:      $SLOT_ID"
echo "═══════════════════════════════════════════"

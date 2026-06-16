#!/usr/bin/env bash
# Test automatizado — Caso de falla: Alquiler SIN conectividad al coordinador
#
# Simula la pérdida de conexión con el coordinador usando el menú interactivo.
#
# FASE A: Estación simulando desconexión
#   - Se inicia banco + coordinador + estación (todo online)
#   - Se envía "3" (Simular desconexion) por FIFO al stdin de la estación
#   - AdministradorRed::ToggleConexion { conectado: false } → handlers liberados
#   - Se simula un alquiler → operación encolada en cola_pendientes (store & forward)
#   - Se verifica que el log del coordinador NO tenga la entrada
# FASE B: Recuperación de conectividad
#   - Se envía "4" (Reconectar) por FIFO → ToggleConexion { conectado: true }
#   - Reconecta al banco y líder → CoordinadorConectado → procesar_cola_pendientes()
#   - La entrada pendiente de Fase A se replica al coordinador
#   - Se verifica que el log del coordinador tenga la entrada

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
FIFO="/tmp/test_alquiler_fifo.$$"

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
# FASE A: Estación simulando desconexión del coordinador
# ═══════════════════════════════════════════════════════════════

info "══════ FASE A: Simular desconexión del coordinador ══════"

# ── 2. Banco + Coordinador ────────────────────────────────────
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)
sleep 1

info "Iniciando NodoCoordinador 1 en 127.0.0.1:$COORD_PORT..."
RUST_LOG=info ./target/release/nodo_coordinador 1 "127.0.0.1:$COORD_PORT" "" &
pids+=($!)
sleep 2

# ── 3. Estación (con FIFO) ────────────────────────────────────
COORD_LIST="127.0.0.1:$COORD_PORT"
info "Creando FIFO para stdin de la estación..."
mkfifo "$FIFO"
exec 3<>"$FIFO"

info "Iniciando Estación $EST_ID (conectada al banco y coordinador)..."
RUST_LOG=info ./target/release/estacion "$EST_ID" "$EST_SLOTS" "127.0.0.1:$EST_PORT" \
    "0.01" "0.01" "$COORD_LIST" "$PAGOS_ADDR" <&3 &
EST_PID=$!
pids+=($EST_PID)
sleep 4

# ── 4. Simular desconexión ─────────────────────────────────────
info "Enviando '3' (Simular desconexion) por FIFO..."
echo "3" >&3
sleep 1

info "Estación ahora opera sin conexión al coordinador (store & forward)"

# ── 5. Alquiler en modo offline ────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Alquilando bici $BICI_ID SIN coordinador (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
sleep 2

# ── 6. Verificar que NO haya entrada en el log del coordinador ─
COORD_LOG="log_coordinador_1.jsonl"
echo ""
info "=== Verificando log del coordinador (Fase A) ==="
ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || echo 0)
if [ "$ALQUILERES" -eq 0 ]; then
    pass "No hay Alquiler en el log (correcto: desconectado del coordinador)"
else
    fail "Hay $ALQUILERES Alquiler(es) en el log — se esperaba 0 (debería estar encolado localmente)"
    cat "$COORD_LOG" 2>/dev/null || true
fi

# ═══════════════════════════════════════════════════════════════
# FASE B: Recuperación de conectividad
# ═══════════════════════════════════════════════════════════════

info ""
info "══════ FASE B: Recuperación de conectividad ══════"

# ── 7. Reconectar vía FIFO ─────────────────────────────────────
info "Enviando '4' (Reconectar) por FIFO..."
echo "4" >&3
sleep 4

info "cola_pendientes preservada — entrada de Fase A será replicada al coordinador"

# ── 8. Verificar log del coordinador (Fase B) ─────────────────
echo ""
info "=== Verificando log del coordinador (Fase B) ==="
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG tras reconexión"
else
    info "Contenido de $COORD_LOG:"
    cat "$COORD_LOG"
    echo ""

    ALQUILERES=$(grep -c '"tipo":"Alquiler"' "$COORD_LOG" 2>/dev/null || true)

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler encontrado en log del coordinador ($ALQUILERES entrada(s)) — store & forward OK"
    else
        fail "No se encontró Alquiler en log del coordinador"
    fi
fi

# ── 9. Verificar log local de estación ─────────────────────────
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
echo "  Caso de Falla — Resumen"
echo "═══════════════════════════════════════════"
echo "  FASE A: desconexión simulada + alquiler"
echo "          → procesado localmente, encolado en cola_pendientes"
echo "  FASE B: reconexión vía FIFO"
echo "          → store & forward: entrada replicada al coordinador"
echo ""
echo "  Bicicleta: $BICI_ID"
echo "  Usuario:   $USER_ID"
echo "  Slot:      $SLOT_ID"
echo "═══════════════════════════════════════════"

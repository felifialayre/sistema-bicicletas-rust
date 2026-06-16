#!/usr/bin/env bash
# Test automatizado — Caso feliz: Detección y registro de posible robo
#
# 1. Modifica constantes (8h → 8s, 600s → 3s) para que el robo
#    se dispare en segundos en vez de horas.
# 2. Compila en release.
# 3. Levanta banco, coordinador y estación.
# 4. Simula un alquiler.
# 5. Espera a que el timer de robos detecte el préstamo vencido.
# 6. Verifica que aparezca un RoboDetectado en el log del coordinador.
# 7. Restaura las constantes originales.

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
# Umbral de robo para el test (en segundos, default 8)
ROBO_THRESHOLD="${8:-8}"
# Intervalo de verificación (en segundos, default 3)
CHECK_INTERVAL="${9:-3}"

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
    restaurar_constantes
    rm -f log_coordinador_1.jsonl log_estacion_*.jsonl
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

# ── Backup y modificación de constantes ────────────────────────
BUSINESS_RS="estacion/src/estacion/business_logic.rs"
ACTOR_RS="estacion/src/estacion/actor_impls.rs"

backup_constantes() {
    cp "$BUSINESS_RS" "${BUSINESS_RS}.bak"
    cp "$ACTOR_RS" "${ACTOR_RS}.bak"
}

restaurar_constantes() {
    if [ -f "${BUSINESS_RS}.bak" ]; then
        mv "${BUSINESS_RS}.bak" "$BUSINESS_RS"
    fi
    if [ -f "${ACTOR_RS}.bak" ]; then
        mv "${ACTOR_RS}.bak" "$ACTOR_RS"
    fi
}

info "Respaldando y modificando constantes para test rápido..."
backup_constantes

# OCHO_HORAS: 8*3600 → $ROBO_THRESHOLD
sed -i "s/const OCHO_HORAS: u64 = 8u64 \* 3600;/const OCHO_HORAS: u64 = ${ROBO_THRESHOLD}u64;/" "$BUSINESS_RS"

# INTERVALO_VERIFICACION_ROBOS: 600 → $CHECK_INTERVAL
sed -i "s/const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(600);/const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(${CHECK_INTERVAL});/" "$ACTOR_RS"

# ── 1. Compilar ────────────────────────────────────────────────
info "Compilando release (con constantes de test)..."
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
sleep 3

# ── 5. Alquiler ───────────────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Alquilando bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID)..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
sleep 2

# ── 6. Esperar detección de robo ──────────────────────────────
TOTAL_WAIT=$((ROBO_THRESHOLD + CHECK_INTERVAL + 5))
info "Esperando ${TOTAL_WAIT}s a que se dispare la detección de robo..."
info "  (umbral=${ROBO_THRESHOLD}s, intervalo=${CHECK_INTERVAL}s)"
sleep "$TOTAL_WAIT"

# ── 7. Verificar log del coordinador ──────────────────────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró log_coordinador_1.jsonl"
else
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ROBOS=$(grep -c "RoboDetectado" "$COORD_LOG" 2>/dev/null || echo "0")
    ALQUILERES=$(grep -c "Alquiler" "$COORD_LOG" 2>/dev/null || echo "0")

    if [ "$ROBOS" -ge 1 ]; then
        pass "RoboDetectado encontrado en log del coordinador ($ROBOS entrada(s))"
    else
        fail "No se encontró RoboDetectado en log del coordinador"
    fi

    if [ "$ALQUILERES" -ge 1 ]; then
        pass "Alquiler encontrado en log del coordinador"
    else
        fail "No se encontró Alquiler en log del coordinador"
    fi
fi

# ── 8. Verificar log local de estación ─────────────────────────
EST_LOG="log_estacion_${EST_ID}.jsonl"
if [ -f "$EST_LOG" ]; then
    info "=== Log local de estación ==="
    cat "$EST_LOG"
    echo ""
    # Si hay entradas en el log local, significa que se persistieron
    # (Store-and-Forward). En el caso feliz con conexión, esto es
    # opcional — la operación se envía al coordinador directamente.
    ENTRIAS=$(wc -l < "$EST_LOG")
    pass "Log local de estación con $ENTRIAS entrada(s) persistidas"
fi

restaurar_constantes

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Feliz — Resumen"
echo "═══════════════════════════════════════════"
echo "  Umbral probado: ${ROBO_THRESHOLD}s (producción: 8h)"
echo "  Intervalo:      ${CHECK_INTERVAL}s (producción: 600s)"
echo "  Bicicleta:      $BICI_ID"
echo "  Usuario:        $USER_ID"
echo "═══════════════════════════════════════════"

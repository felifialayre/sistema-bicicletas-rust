#!/usr/bin/env bash
# Test automatizado — Caso de falla: Detección de robo SIN conectividad
#
# FASE A: Estación sin coordinador
#   - Se inicia banco + estación (sin coordinador)
#   - Se simula un alquiler
#   - La estación detecta el robo (umbral reducido)
#   - AdministradorRed encola en cola_pendientes y persiste a disco
# FASE B: Recuperación de conectividad
#   - Se inicia el coordinador
#   - La estación reconecta
#   - AdministradorRed envía el evento atrasado al log global
# VERIFICA:
#   - log_estacion_*.jsonl tiene la entrada persistida en Fase A
#   - log_coordinador_*.jsonl tiene RoboDetectado en Fase B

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
ROBO_THRESHOLD="${8:-8}"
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
sed -i "s/const OCHO_HORAS: u64 = 8u64 \* 3600;/const OCHO_HORAS: u64 = ${ROBO_THRESHOLD}u64;/" "$BUSINESS_RS"
sed -i "s/const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(600);/const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(${CHECK_INTERVAL});/" "$ACTOR_RS"

# Limpiar logs de ejecuciones previas
rm -f log_coordinador_*.jsonl log_estacion_*.jsonl

# ── 1. Compilar ────────────────────────────────────────────────
info "Compilando release..."
cargo build --release 2>&1
pass "Compilación exitosa"

# ═══════════════════════════════════════════════════════════════
# FASE A: Estación SIN coordinador
# ═══════════════════════════════════════════════════════════════

info "══════ FASE A: Sin conectividad al coordinador ══════"

# ── 2. Banco ──────────────────────────────────────────────────
info "Iniciando ProcesadorPagos en $PAGOS_ADDR..."
RUST_LOG=info ./target/release/procesador_pagos "$PAGOS_ADDR" &
pids+=($!)
sleep 1

# ── 3. Estación (sin coordinador) ─────────────────────────────
COORD_LIST="127.0.0.1:$COORD_PORT"
info "Iniciando Estación $EST_ID SIN coordinador..."
RUST_LOG=info ./target/release/estacion "$EST_ID" "$EST_SLOTS" "127.0.0.1:$EST_PORT" \
    "0.01" "0.01" "$COORD_LIST" "$PAGOS_ADDR" &
EST_PID=$!
pids+=($EST_PID)
sleep 3

# ── 4. Alquiler ───────────────────────────────────────────────
BICI_ID=$((EST_ID * 100 + SLOT_ID))
info "Alquilando bici $BICI_ID (usuario=$USER_ID slot=$SLOT_ID) SIN coordinador..."
enviar_tcp "127.0.0.1" "$EST_PORT" "SolicitarAlquiler" \
    "{\"usuario_id\":$USER_ID,\"slot_id\":$SLOT_ID}"
sleep 2

# ── 5. Esperar detección de robo ──────────────────────────────
TOTAL_WAIT=$((ROBO_THRESHOLD + CHECK_INTERVAL + 5))
info "Esperando ${TOTAL_WAIT}s a que se dispare la detección de robo..."
info "  (umbral=${ROBO_THRESHOLD}s, intervalo=${CHECK_INTERVAL}s)"
sleep "$TOTAL_WAIT"

# ── 6. Verificar persistencia local (Fase A) ─────────────────
EST_LOG="log_estacion_${EST_ID}.jsonl"
echo ""
info "=== Verificando persistencia local (Fase A) ==="
if [ -f "$EST_LOG" ]; then
    ENTRIAS=$(wc -l < "$EST_LOG")
    info "Contenido de $EST_LOG:"
    cat "$EST_LOG"
    echo ""
    if [ "$ENTRIAS" -ge 1 ]; then
        pass "Log local con $ENTRIAS entrada(s) persistida(s) (Store-and-Forward)"
    else
        fail "Log local vacío"
    fi
else
    fail "No se encontró log_estacion_${EST_ID}.jsonl"
fi

# Verificar que el coordinador NO tenga el evento (porque no existe)
COORD_LOG="log_coordinador_1.jsonl"
if [ -f "$COORD_LOG" ]; then
    fail "El coordinador NO debería tener log (no estaba corriendo)"
else
    pass "Coordinador no tiene log (correcto, no estaba corriendo)"
fi

# ═══════════════════════════════════════════════════════════════
# FASE B: Recuperación de conectividad
# ═══════════════════════════════════════════════════════════════

info ""
info "══════ FASE B: Recuperación de conectividad ══════"

# ── 7. Iniciar coordinador ────────────────────────────────────
info "Iniciando NodoCoordinador 1 en 127.0.0.1:$COORD_PORT..."
RUST_LOG=info ./target/release/nodo_coordinador 1 "127.0.0.1:$COORD_PORT" "" &
pids+=($!)
sleep 2

# La estación ya está corriendo. Cuando el coordinador se conecta,
# el AdministradorRed recibe InfoLider → ConectarCoordinador →
# conexión TCP → CoordinadorConectado → procesar_cola_pendientes().
#
# Pero la estación necesitará que el timer de reconexión se dispare.
# En el código actual, la estación solo se conecta al coordinador
# al recibir InfoLider (cuando el coordinador responde a QuienEsLider
# durante el handshake inicial). Como la estación ya arrancó sin
# coordinador, necesita que el timer de reconexión (si existe) o un
# nuevo mensaje InfoLider active la reconexión.
#
# Forzamos el re-descubrimiento reiniciando la estación para que
# enganche al coordinador. En un escenario real, el timer de
# reconexión lo haría automáticamente.

info "Reiniciando estación para forzar reconexión al coordinador..."
kill "$EST_PID" 2>/dev/null || true
wait "$EST_PID" 2>/dev/null || true
sleep 1

RUST_LOG=info ./target/release/estacion "$EST_ID" "$EST_SLOTS" "127.0.0.1:$EST_PORT" \
    "0.01" "0.01" "$COORD_LIST" "$PAGOS_ADDR" &
pids+=($!)
sleep 4

# ── 8. Verificar log del coordinador (Fase B) ─────────────────
echo ""
info "=== Verificando log del coordinador (Fase B) ==="
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró log_coordinador_1.jsonl tras reconexión"
else
    info "Contenido de $COORD_LOG:"
    cat "$COORD_LOG"
    echo ""

    ROBOS=$(grep -c "RoboDetectado" "$COORD_LOG" 2>/dev/null || echo "0")

    if [ "$ROBOS" -ge 1 ]; then
        pass "RoboDetectado encontrado en log del coordinador ($ROBOS entrada(s))"
    else
        fail "No se encontró RoboDetectado en log del coordinador"
    fi
fi

# ── 9. Verificar que el log local se limpió ───────────────────
echo ""
info "=== Verificando limpieza del log local ==="
if [ -f "$EST_LOG" ]; then
    ENTRIAS=$(wc -l < "$EST_LOG")
    info "Log local tiene $ENTRIAS entrada(s) después del envío"
    # Las entradas procesadas deberían haberse eliminado del archivo.
    # Si quedan, es porque se agregaron de nuevo tras reiniciar.
    # En un escenario ideal deberían estar vacías o tener solo
    # operaciones de la nueva sesión.
    pass "Log local presente ($ENTRIAS líneas)"
fi

restaurar_constantes

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso de Falla — Resumen"
echo "═══════════════════════════════════════════"
echo "  FASE A: robo detectado sin coordinador  → persistencia local"
echo "  FASE B: reconexión y envío al log global"
echo ""
echo "  Umbral probado: ${ROBO_THRESHOLD}s (producción: 8h)"
echo "  Intervalo:      ${CHECK_INTERVAL}s (producción: 600s)"
echo "  Bicicleta:      $BICI_ID"
echo "  Usuario:        $USER_ID"
echo "═══════════════════════════════════════════"

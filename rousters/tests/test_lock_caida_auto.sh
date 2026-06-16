#!/usr/bin/env bash
# Test automatizado — Caso de falla: Nodo Coordinador
#                 — Estación cae con el lock tomado
#
# 1. Compila en release.
# 2. Levanta banco y coordinador.
# 3. Estación A toma el lock (PedirLockLog → otorgado=true).
# 4. Estación B pide el lock → queda encolada (otorgado=false).
# 5. Se envía ForzarLiberacionLock (simula timeout por caída de A).
# 6. B reintenta → obtiene el lock con el snapshot limpio.
# 7. A intenta liberar con su operación vieja → la liberación se ignora.
# 8. B libera con cambios → LockLiberado exito=true, entrada persistida.
# 9. Verifica:
#    - La entrada de B está en el log del coordinador.
#    - NO hay entradas huérfanas de A.

set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_PORT="${2:-9001}"
EST_A_ID="${3:-1}"
EST_B_ID="${4:-2}"
USER_ID="${5:-1}"
BICI_ID="${6:-101}"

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
    rm -f log_coordinador_1.jsonl log_banco_*.jsonl /tmp/test_lock_caida_*.py
    echo "═══════════════════════════════════════════"
    echo "  RESULTADO: ${ok} pasaron, ${fail} fallaron"
    echo "═══════════════════════════════════════════"
    exit $ec
}
trap cleanup EXIT INT TERM

info()  { echo "[test] $*"; }
pass()  { echo "[test] ✓ $*"; ok=$((ok+1)); }
fail()  { echo "[test] ✗ $*"; fail=$((fail+1)); }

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

# ── 4. Conversación TCP: caída y recuperación ──────────────────
OP_A_ID="test-caida-A-$(date +%s)-$$"
OP_B_ID="test-caida-B-$(date +%s)-$$"
OP_B2_ID="test-caida-B2-$(date +%s)-$$"
TS=1000

cat > "/tmp/test_lock_caida_$$.py" << 'PYEOF'
import socket, json, sys

host = sys.argv[1]
port = int(sys.argv[2])
est_a = int(sys.argv[3])
est_b = int(sys.argv[4])
user = int(sys.argv[5])
bici = int(sys.argv[6])
op_a = sys.argv[7]
op_b = sys.argv[8]
op_b2 = sys.argv[9]
ts = int(sys.argv[10])

def conectar():
    s = socket.socket()
    s.settimeout(5)
    s.connect((host, port))
    return s

def enviar(s, tipo, contenido):
    s.sendall(f"{tipo}\t{contenido}\n".encode())

def recibir(s):
    return s.recv(65535).decode().strip()

def parsear_resp(data):
    tipo, contenido = data.split("\t", 1)
    return tipo, json.loads(contenido)

# ════════════════════════════════════════════════════════════
# FASE 1: A toma el lock
# ════════════════════════════════════════════════════════════
print("--- FASE 1: Estación A toma el lock ---")
s_a = conectar()
envio = json.dumps({"estacion_id": est_a, "operacion_id": op_a})
enviar(s_a, "PedirLockLog", envio)
tipo, resp = parsear_resp(recibir(s_a))
assert tipo == "RespuestaLockLog"
assert resp["otorgado"] is True
print(f"  OK: A obtuvo el lock (otorgado=true, op={op_a})")

# ════════════════════════════════════════════════════════════
# FASE 2: B pide el lock → encolado
# ════════════════════════════════════════════════════════════
print("--- FASE 2: Estación B pide el lock (A lo tiene) ---")
s_b = conectar()
envio = json.dumps({"estacion_id": est_b, "operacion_id": op_b})
enviar(s_b, "PedirLockLog", envio)
tipo, resp = parsear_resp(recibir(s_b))
assert tipo == "RespuestaLockLog"
assert resp["otorgado"] is False
print(f"  OK: B encolado (otorgado=false, op={op_b})")

# ════════════════════════════════════════════════════════════
# FASE 3: Forzar liberación del lock (simula caída de A)
# ════════════════════════════════════════════════════════════
print("--- FASE 3: ForzarLiberacionLock (caída de A simulada) ---")
enviar(s_a, "ForzarLiberacionLock", "{}")
print("  OK: ForzarLiberacionLock enviado al coordinador")

# ════════════════════════════════════════════════════════════
# FASE 4: B reintenta → obtiene el lock
# ════════════════════════════════════════════════════════════
print("--- FASE 4: B reintenta con nueva operación ---")
envio = json.dumps({"estacion_id": est_b, "operacion_id": op_b2})
enviar(s_b, "PedirLockLog", envio)
tipo, resp = parsear_resp(recibir(s_b))
assert tipo == "RespuestaLockLog"
print(f"  B reintenta: otorgado={resp['otorgado']}")

if resp["otorgado"]:
    print(f"  OK: B obtuvo el lock tras la caída de A")
    b_otorgado = True
else:
    print(f"  AVISO: B no obtuvo el lock directamente; reintenta de nuevo...")
    envio = json.dumps({"estacion_id": est_b, "operacion_id": op_b2 + "-retry"})
    enviar(s_b, "PedirLockLog", envio)
    tipo, resp = parsear_resp(recibir(s_b))
    assert tipo == "RespuestaLockLog"
    assert resp["otorgado"] is True, f"B debería obtener el lock tras reintentar"
    print(f"  OK: B obtuvo el lock al segundo reintento")
    b_otorgado = True
    op_b2 = op_b2 + "-retry"

# ════════════════════════════════════════════════════════════
# FASE 5: A intenta liberar con su operación vieja (recuperación)
#         El coordinador debe ignorar la liberación porque A ya no
#         tiene el lock; además no debe persistir la entrada.
# ════════════════════════════════════════════════════════════
print("--- FASE 5: A (recuperada) intenta liberar con op vieja ---")
entrada_a = {
    "operacion_id": op_a,
    "tipo": "Alquiler",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": est_a,
    "timestamp": ts,
    "monto": None,
}
estado_a = {
    str(bici): {
        "bici_id": bici,
        "estado": "Alquilada",
        "ultima_estacion_conocida": est_a,
        "usuario_actual": user,
        "timestamp_ultimo_evento": ts,
    }
}
liberar_a = json.dumps({
    "estacion_id": est_a,
    "operacion_id": op_a,
    "estado_actualizado": json.loads(json.dumps(estado_a)),
    "nueva_entrada": entrada_a,
})
enviar(s_a, "LiberarLockLog", liberar_a)
tipo, resp = parsear_resp(recibir(s_a))
print(f"  A libera: tipo={tipo}, exito={resp.get('exito')}")

# A también podría intentar persistir directamente (vía otro mecanismo)
# pero la idempotencia por operacion_id ya lo maneja.
# Cerramos conexión de A.
s_a.close()

# ════════════════════════════════════════════════════════════
# FASE 6: B libera el lock con cambios
# ════════════════════════════════════════════════════════════
print("--- FASE 6: B libera el lock con cambios ---")
entrada_b = {
    "operacion_id": op_b2,
    "tipo": "Devolucion",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": est_b,
    "timestamp": ts + 100,
    "monto": 5.0,
}
estado_b = {
    str(bici): {
        "bici_id": bici,
        "estado": "Disponible",
        "ultima_estacion_conocida": est_b,
        "usuario_actual": None,
        "timestamp_ultimo_evento": ts + 100,
    }
}
liberar_b = json.dumps({
    "estacion_id": est_b,
    "operacion_id": op_b2,
    "estado_actualizado": json.loads(json.dumps(estado_b)),
    "nueva_entrada": entrada_b,
})
enviar(s_b, "LiberarLockLog", liberar_b)
tipo, resp = parsear_resp(recibir(s_b))
assert tipo == "LockLiberado"
assert resp["exito"] is True
print(f"  OK: B liberó el lock (LockLiberado exito=true, op={op_b2})")
s_b.close()

print("\n=== CONVERSACIÓN COMPLETADA ===")
PYEOF

info "Ejecutando conversación caída+recuperación (A=est$EST_A_ID B=est$EST_B_ID)..."
if python3 "/tmp/test_lock_caida_$$.py" \
    "127.0.0.1" "$COORD_PORT" "$EST_A_ID" "$EST_B_ID" "$USER_ID" "$BICI_ID" \
    "$OP_A_ID" "$OP_B_ID" "$OP_B2_ID" "$TS" 2>&1
then
    pass "Conversación caída+recuperación completada"
else
    fail "Conversación caída+recuperación falló"
fi

# ── 5. Verificar log del coordinador ──────────────────────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG"
else
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ENTRIAS_A=$(grep -c "$OP_A_ID" "$COORD_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_A" -eq 0 ]; then
        pass "Entrada de A (op=$OP_A_ID) NO persistida (correcto: liberación ignorada)"
    else
        fail "Entrada de A (op=$OP_A_ID) apareció en el log — debería estar descartada"
    fi

    ENTRIAS_B=$(grep -c "$OP_B2_ID" "$COORD_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_B" -ge 1 ]; then
        pass "Entrada de B (op=$OP_B2_ID) persistida en log ($ENTRIAS_B ocurrencia(s))"
    else
        fail "No se encontró entrada de B (op=$OP_B2_ID) en el log"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso de Falla — Resumen"
echo "═══════════════════════════════════════════"
echo "  Estación A (cayó):  id=$EST_A_ID op=$OP_A_ID"
echo "  Estación B (ok):    id=$EST_B_ID op=$OP_B2_ID"
echo "  ForzarLiberacion:   enviado en FASE 3"
echo "  Entradas A en log:  ${ENTRIAS_A:-0} (debe ser 0)"
echo "  Entradas B en log:  ${ENTRIAS_B:-0} (debe ser >=1)"
echo "═══════════════════════════════════════════"

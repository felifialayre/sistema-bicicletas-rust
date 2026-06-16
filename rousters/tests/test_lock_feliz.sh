#!/usr/bin/env bash
# Test automatizado — Caso feliz: Nodo Coordinador
#                 — Estación toma y libera el lock del log
#
# 1. Compila en release.
# 2. Levanta banco y coordinador.
# 3. Envía PedirLockLog → recibe RespuestaLockLog (otorgado=true + snapshot).
# 4. Envía LiberarLockLog con estado actualizado → recibe LockLiberado (exito=true).
# 5. Verifica que la entrada esté persistida en el log del coordinador.

set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_PORT="${2:-9001}"
EST_ID="${3:-1}"
USER_ID="${4:-1}"
BICI_ID="${5:-101}"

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
    rm -f log_coordinador_1.jsonl log_banco_*.jsonl /tmp/test_lock_conv_*.py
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

# ── 4. Conversación TCP: PedirLockLog → LiberarLockLog ────────
OPERACION_ID="test-lock-$(date +%s)-$$"

cat > "/tmp/test_lock_conv_$$.py" << 'PYEOF'
import socket, json, sys

host = sys.argv[1]
port = int(sys.argv[2])
estacion_id = int(sys.argv[3])
operacion_id = sys.argv[4]
usuario_id = int(sys.argv[5])
bici_id = int(sys.argv[6])

s = socket.socket()
s.settimeout(5)
s.connect((host, port))

# ── PedirLockLog ──────────────────────────────────────────────
pedido = json.dumps({"estacion_id": estacion_id, "operacion_id": operacion_id})
s.sendall(f"PedirLockLog\t{pedido}\n".encode())
data = s.recv(65535).decode().strip()

tipo, contenido = data.split("\t", 1)
resp = json.loads(contenido)

assert tipo == "RespuestaLockLog", f"Esperado RespuestaLockLog, obtenido {tipo}"
assert resp["otorgado"] is True, f"Lock no otorgado: {resp}"
assert resp["operacion_id"] == operacion_id, \
    f"operacion_id no coincide: {resp['operacion_id']}"

print(f"OK: RespuestaLockLog — otorgado=true, op={resp['operacion_id']}")
estado_actual = resp.get("estado_actual", {})
print(f"    estado_actual: {json.dumps(estado_actual)}")

# ── LiberarLockLog ────────────────────────────────────────────
nueva_entrada = {
    "operacion_id": operacion_id,
    "tipo": "Alquiler",
    "bici_id": bici_id,
    "usuario_id": usuario_id,
    "estacion_id": estacion_id,
    "timestamp": 1000,
    "monto": None,
}
estado_actualizado = {
    str(bici_id): {
        "bici_id": bici_id,
        "estado": "Alquilada",
        "ultima_estacion_conocida": estacion_id,
        "usuario_actual": usuario_id,
        "timestamp_ultimo_evento": 1000,
    }
}
liberar = json.dumps({
    "estacion_id": estacion_id,
    "operacion_id": operacion_id,
    "estado_actualizado": json.loads(json.dumps(estado_actualizado)),
    "nueva_entrada": nueva_entrada,
})
s.sendall(f"LiberarLockLog\t{liberar}\n".encode())
data2 = s.recv(65535).decode().strip()

tipo2, contenido2 = data2.split("\t", 1)
resp2 = json.loads(contenido2)

assert tipo2 == "LockLiberado", f"Esperado LockLiberado, obtenido {tipo2}"
assert resp2["exito"] is True, f"Lock no liberado: {resp2}"
assert resp2["operacion_id"] == operacion_id, \
    f"operacion_id no coincide: {resp2['operacion_id']}"

print(f"OK: LockLiberado — exito=true, op={resp2['operacion_id']}")
s.close()
PYEOF

info "Ejecutando conversación lock (estacion=$EST_ID op=$OPERACION_ID bici=$BICI_ID)..."
if python3 "/tmp/test_lock_conv_$$.py" \
    "127.0.0.1" "$COORD_PORT" "$EST_ID" "$OPERACION_ID" "$USER_ID" "$BICI_ID" 2>&1
then
    pass "Conversación PedirLockLog → LiberarLockLog completada"
else
    fail "Conversación lock falló"
fi

# ── 5. Verificar persistencia en log del coordinador ──────────
COORD_LOG="log_coordinador_1.jsonl"
echo ""
if [ ! -f "$COORD_LOG" ]; then
    fail "No se encontró $COORD_LOG"
else
    info "=== Log del coordinador ==="
    cat "$COORD_LOG"
    echo ""

    ENTRIAS=$(grep -c "$OPERACION_ID" "$COORD_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS" -ge 1 ]; then
        pass "Entrada persistida en log del coordinador ($ENTRIAS ocurrencia(s))"
    else
        fail "No se encontró entrada con operacion_id=$OPERACION_ID"
    fi

    ENTRADA=$(grep "$OPERACION_ID" "$COORD_LOG" | head -1)
    if echo "$ENTRADA" | grep -q "\"bici_id\":$BICI_ID"; then
        pass "bici_id=$BICI_ID coincide en entrada persistida"
    else
        fail "bici_id=$BICI_ID no encontrado en entrada persistida"
    fi
    if echo "$ENTRADA" | grep -q "\"usuario_id\":$USER_ID"; then
        pass "usuario_id=$USER_ID coincide en entrada persistida"
    else
        fail "usuario_id=$USER_ID no encontrado en entrada persistida"
    fi
    if echo "$ENTRADA" | grep -q "\"estacion_id\":$EST_ID"; then
        pass "estacion_id=$EST_ID coincide en entrada persistida"
    else
        fail "estacion_id=$EST_ID no encontrado en entrada persistida"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Feliz — Resumen"
echo "═══════════════════════════════════════════"
echo "  Operación:  $OPERACION_ID"
echo "  Estación:   $EST_ID"
echo "  Usuario:    $USER_ID"
echo "  Bicicleta:  $BICI_ID"
echo "═══════════════════════════════════════════"

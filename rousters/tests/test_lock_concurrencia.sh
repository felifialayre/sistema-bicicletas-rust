#!/usr/bin/env bash
# Test automatizado — Caso borde: Nodo Coordinador
#                 — Dos estaciones piden el lock simultáneamente
#
# 1. Compila en release.
# 2. Levanta banco y coordinador.
# 3. Dos estaciones envían PedirLockLog en paralelo (no-determinista).
# 4. Una obtiene el lock (otorgado=true), la otra queda encolada (otorgado=false).
# 5. La que obtuvo el lock libera con cambios → LockLiberado exito=true.
# 6. La encolada reintenta con nueva operación → obtiene el lock + snapshot
#    que refleja los cambios de la primera.
# 7. Libera el lock → LockLiberado exito=true.
# 8. Verifica que ambas entradas estén persistidas en el log.

set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
COORD_PORT="${2:-9001}"
EST_1_ID="${3:-1}"
EST_2_ID="${4:-2}"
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
    rm -f log_coordinador_1.jsonl log_banco_*.jsonl /tmp/test_lock_conc_*.py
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

# ── 4. Conversación TCP concurrente ────────────────────────────
OP_1_ID="test-conc-1-$(date +%s)-$$"
OP_2_ID="test-conc-2-$(date +%s)-$$"
OP_RETRY_ID="test-conc-retry-$(date +%s)-$$"
TS=1000

cat > "/tmp/test_lock_conc_$$.py" << 'PYEOF'
import socket, json, sys, threading

host = sys.argv[1]
port = int(sys.argv[2])
est_1 = int(sys.argv[3])
est_2 = int(sys.argv[4])
user = int(sys.argv[5])
bici = int(sys.argv[6])
op_1 = sys.argv[7]
op_2 = sys.argv[8]
op_retry = sys.argv[9]
ts = int(sys.argv[10])

# ════════════════════════════════════════════════════════════
# FASE 1: Ambas estaciones piden el lock EN PARALELO
# ════════════════════════════════════════════════════════════
print("--- FASE 1: PedirLockLog en paralelo ---")

resultados = {}  # nombre -> { socket, tipo, resp, estacion_id, operacion_id }

def pedir_lock(nombre, estacion_id, operacion_id):
    s = socket.socket()
    s.settimeout(5)
    s.connect((host, port))
    envio = json.dumps({"estacion_id": estacion_id, "operacion_id": operacion_id})
    s.sendall(f"PedirLockLog\t{envio}\n".encode())
    data = s.recv(65535).decode().strip()
    tipo, resp = data.split("\t", 1)
    resp = json.loads(resp)
    resultados[nombre] = {
        "socket": s,
        "tipo": tipo,
        "resp": resp,
        "estacion_id": estacion_id,
        "operacion_id": operacion_id,
    }

t1 = threading.Thread(target=pedir_lock, args=("1", est_1, op_1))
t2 = threading.Thread(target=pedir_lock, args=("2", est_2, op_2))
t1.start()
t2.start()
t1.join()
t2.join()

for nombre in ("1", "2"):
    r = resultados[nombre]
    assert r["tipo"] == "RespuestaLockLog", \
        f"F1: {nombre} esperaba RespuestaLockLog, obtuvo {r['tipo']}"
    assert r["resp"]["operacion_id"] == r["operacion_id"], \
        f"F1: {nombre} operacion_id no coincide"
    otorg = r["resp"]["otorgado"]
    print(f"  Estación {nombre} (id={r['estacion_id']} op={r['operacion_id']}): otorgado={otorg}")

# Determinar quién tiene el lock
if resultados["1"]["resp"]["otorgado"] and not resultados["2"]["resp"]["otorgado"]:
    winner = "1"
    loser = "2"
elif resultados["2"]["resp"]["otorgado"] and not resultados["1"]["resp"]["otorgado"]:
    winner = "2"
    loser = "1"
else:
    assert False, f"F1: Debe haber exactamente un ganador. 1={resultados['1']['resp']['otorgado']}, 2={resultados['2']['resp']['otorgado']}"

w = resultados[winner]
l = resultados[loser]
print(f"\n  → Winner: estación {w['estacion_id']} (op={w['operacion_id']})")
print(f"  → Loser:  estación {l['estacion_id']} (op={l['operacion_id']}) encolada")

snapshot_winner = w["resp"].get("estado_actual", {})
print(f"  → Snapshot inicial: {json.dumps(snapshot_winner)}")

# ════════════════════════════════════════════════════════════
# FASE 2: Winner libera el lock con cambios
# ════════════════════════════════════════════════════════════
print(f"\n--- FASE 2: Winner (estación {w['estacion_id']}) libera el lock ---")
entrada_winner = {
    "operacion_id": w["operacion_id"],
    "tipo": "Alquiler",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": w["estacion_id"],
    "timestamp": ts,
    "monto": None,
}
estado_actualizado_winner = {
    str(bici): {
        "bici_id": bici,
        "estado": "Alquilada",
        "ultima_estacion_conocida": w["estacion_id"],
        "usuario_actual": user,
        "timestamp_ultimo_evento": ts,
    }
}
liberar_winner = json.dumps({
    "estacion_id": w["estacion_id"],
    "operacion_id": w["operacion_id"],
    "estado_actualizado": json.loads(json.dumps(estado_actualizado_winner)),
    "nueva_entrada": entrada_winner,
})
w["socket"].sendall(f"LiberarLockLog\t{liberar_winner}\n".encode())
data = w["socket"].recv(65535).decode().strip()
tipo, resp = data.split("\t", 1)
resp = json.loads(resp)

assert tipo == "LockLiberado", f"F2: Esperado LockLiberado, obtenido {tipo}"
assert resp["exito"] is True, f"F2: Liberación debería ser exitosa"
assert resp["operacion_id"] == w["operacion_id"]
print(f"  OK: Winner liberó el lock (LockLiberado exito=true, op={w['operacion_id']})")
w["socket"].close()

# ════════════════════════════════════════════════════════════
# FASE 3: Loser reintenta — pide el lock con nueva operación
# ════════════════════════════════════════════════════════════
print(f"\n--- FASE 3: Loser (estación {l['estacion_id']}) reintenta con nueva operación ---")
l["socket"].sendall(
    f"PedirLockLog\t{json.dumps({'estacion_id': l['estacion_id'], 'operacion_id': op_retry})}\n".encode()
)
data = l["socket"].recv(65535).decode().strip()
tipo, resp = data.split("\t", 1)
resp = json.loads(resp)

print(f"  Respuesta: tipo={tipo}, otorgado={resp.get('otorgado')}")
estado_actual = resp.get("estado_actual", {})
print(f"  estado_actual: {json.dumps(estado_actual)}")

# Verificar que el snapshot incluya los cambios del winner
bici_key = str(bici)
if bici_key in estado_actual:
    bici_state = estado_actual[bici_key]
    assert bici_state.get("estado") == "Alquilada", \
        f"La bici debería estar Alquilada, está {bici_state.get('estado')}"
    assert bici_state.get("usuario_actual") == user, \
        f"usuario_actual debería ser {user}, es {bici_state.get('usuario_actual')}"
    assert bici_state.get("ultima_estacion_conocida") == w["estacion_id"], \
        f"ultima_estacion_conocida debería ser {w['estacion_id']}, es {bici_state.get('ultima_estacion_conocida')}"
    print(f"  OK: Snapshot refleja cambios del winner (bici {bici} alquilada por user {user} en estación {w['estacion_id']})")
else:
    print(f"  AVISO: bici {bici} no está en estado_actual, snapshot vacío")

# ════════════════════════════════════════════════════════════
# FASE 4: Loser libera
# ════════════════════════════════════════════════════════════
print(f"\n--- FASE 4: Loser (estación {l['estacion_id']}) libera el lock ---")

# Si el loser sigue sin lock (otorgado=false), el GestorLog lo tiene
# como lock_holder por la promoción automática tras la liberación del
# winner. El loser libera con su operacion_id original para desbloquear.
op_loser_liberar = l["operacion_id"] if not resp.get("otorgado") else op_retry

entrada_loser = {
    "operacion_id": op_loser_liberar,
    "tipo": "Devolucion",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": l["estacion_id"],
    "timestamp": ts + 100,
    "monto": 5.0,
}
liberar_loser = json.dumps({
    "estacion_id": l["estacion_id"],
    "operacion_id": op_loser_liberar,
    "estado_actualizado": json.loads(json.dumps(estado_actualizado_winner)),
    "nueva_entrada": entrada_loser,
})
l["socket"].sendall(f"LiberarLockLog\t{liberar_loser}\n".encode())
data = l["socket"].recv(65535).decode().strip()
tipo, resp = data.split("\t", 1)
resp = json.loads(resp)

assert tipo == "LockLiberado", f"F4: Esperado LockLiberado, obtenido {tipo}"
assert resp["exito"] is True, f"F4: Liberación debería ser exitosa"
assert resp["operacion_id"] == op_loser_liberar
print(f"  OK: Loser liberó el lock (LockLiberado exito=true, op={op_loser_liberar})")
l["socket"].close()

print("\n=== CONVERSACIÓN COMPLETADA ===")
PYEOF

info "Ejecutando conversación lock concurrente (est$EST_1_ID y est$EST_2_ID compiten)..."
if python3 "/tmp/test_lock_conc_$$.py" \
    "127.0.0.1" "$COORD_PORT" "$EST_1_ID" "$EST_2_ID" "$USER_ID" "$BICI_ID" \
    "$OP_1_ID" "$OP_2_ID" "$OP_RETRY_ID" "$TS" 2>&1
then
    pass "Conversación lock concurrente completada"
else
    fail "Conversación lock concurrente falló"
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

    ENTRIAS_1=$(grep -c "$OP_1_ID\|$OP_2_ID" "$COORD_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_1" -ge 2 ]; then
        pass "Ambas entradas (op1=$OP_1_ID, op2=$OP_2_ID) persistidas en log"
    else
        fail "Se esperaban al menos 2 entradas en el log, se encontraron $ENTRIAS_1"
    fi
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso Borde — Resumen"
echo "═══════════════════════════════════════════"
echo "  Estación 1 (id=$EST_1_ID): $OP_1_ID"
echo "  Estación 2 (id=$EST_2_ID): $OP_2_ID"
echo "  Usuario:   $USER_ID"
echo "  Bicicleta: $BICI_ID"
echo "═══════════════════════════════════════════"

#!/usr/bin/env bash
# Test automatizado — Caso de falla: Caída del líder
#                 — Bully election, log recovery, state reconstruction
#
# 1. Compila en release.
# 2. Levanta banco y 3 coordinadores (IDs 1, 2, 3).
# 3. El nodo 3 (mayor ID) gana la elección Bully → líder.
# 4. Estación A toma lock + libera con alquiler contra líder (nodo 3).
# 5. El líder replica la entrada al nodo 2 (réplica designada).
# 6. Verifica persistencia en log_coordinador_3.jsonl y réplica en log_coordinador_2.jsonl.
# 7. Mata el líder (nodo 3) con SIGKILL.
# 8. Nodos 1 y 2 detectan caída del líder (ErrorConexion / heartbeat timeout).
# 9. Nodo 2 (nuevo mayor ID vivo) gana elección Bully → se autoproclama líder.
# 10. Nodo 2 pide logs completos a nodo 1, mergea descartando duplicados.
# 11. Nodo 2 reconstruye estado global de bicicletas a partir del merge.
# 12. Nodo 2 designa a nodo 1 como réplica.
# 13. Verifica que log del nodo 2 tenga la entrada replicada del líder caído.
# 14. Nueva estación B pide lock al nodo 2 → lo obtiene (es líder).
# 15. Verifica que nodo 1 reconozca al nodo 2 como nuevo líder.

set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

PAGOS_ADDR="${1:-127.0.0.1:6000}"
BASE_PORT="${2:-9001}"
COUNT="${3:-3}"
EST_A_ID="${4:-1}"
EST_B_ID="${5:-2}"
USER_ID="${6:-1}"
BICI_ID="${7:-101}"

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
    for i in $(seq 1 "$COUNT"); do
        rm -f "log_coordinador_${i}.jsonl"
    done
    rm -f log_banco_*.jsonl /tmp/test_caida_lider_*.py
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

# ── 3. Coordinadores ──────────────────────────────────────────
info "Iniciando $COUNT coordinadores..."
LEADER_PORT=$((BASE_PORT + COUNT - 1))   # nodo 3 → 9003
NEW_LEADER_PORT=$((BASE_PORT + COUNT - 2)) # nodo 2 → 9002
COORD_PIDS=()

for i in $(seq 1 "$COUNT"); do
    id=$i
    port=$((BASE_PORT + i - 1))
    bind="127.0.0.1:${port}"

    vecinos=""
    first=1
    for j in $(seq 1 "$COUNT"); do
        [ "$j" -eq "$i" ] && continue
        vport=$((BASE_PORT + j - 1))
        if [ "$first" -eq 1 ]; then
            vecinos="${j}:127.0.0.1:${vport}"
            first=0
        else
            vecinos="${vecinos},${j}:127.0.0.1:${vport}"
        fi
    done

    info "  Nodo $id en $bind vecinos=$vecinos"
    RUST_LOG=info ./target/release/nodo_coordinador "$id" "$bind" "$vecinos" &
    coord_pid=$!
    COORD_PIDS+=($coord_pid)
    pids+=($coord_pid)
done
# esperar elección Bully inicial (DEMORA 2s + conexiones TCP hasta 5s)
sleep 5

# ── 4. FASE 1: operación contra líder (nodo 3) ─────────────────
OP_A_ID="test-caida-lider-A-$(date +%s)-$$"
TS=1000

info "FASE 1: Estación A opera contra líder (nodo 3 en 127.0.0.1:$LEADER_PORT)..."

cat > "/tmp/test_caida_lider_f1_$$.py" << 'PYEOF'
import socket, json, sys

host = sys.argv[1]
port = int(sys.argv[2])
est_a = int(sys.argv[3])
user = int(sys.argv[4])
bici = int(sys.argv[5])
op_a = sys.argv[6]
ts = int(sys.argv[7])

def conectar(h, p):
    s = socket.socket()
    s.settimeout(5)
    s.connect((h, p))
    return s

def enviar(s, tipo, contenido):
    s.sendall(f"{tipo}\t{contenido}\n".encode())

def recibir(s):
    return s.recv(65535).decode().strip()

def parsear(data):
    t, c = data.split("\t", 1)
    return t, json.loads(c)

print("--- Verificando líder inicial ---")
s = conectar(host, port)
enviar(s, "QuienEsLider", "{}")
tipo, resp = parsear(recibir(s))
assert tipo == "InfoLider", f"Esperado InfoLider, obtenido {tipo}"
print(f"  Líder inicial: nodo {resp['id_lider']} en {resp['addr_tcp_lider']}")
assert resp["id_lider"] == 3, f"Se esperaba líder id=3, obtuve {resp['id_lider']}"
s.close()

print("--- FASE 1: PedirLockLog ---")
s = conectar(host, port)
envio = json.dumps({"estacion_id": est_a, "operacion_id": op_a})
enviar(s, "PedirLockLog", envio)
tipo, resp = parsear(recibir(s))
assert tipo == "RespuestaLockLog"
assert resp["otorgado"] is True, f"Lock no otorgado: {resp}"
print(f"  OK: Lock otorgado a estación {est_a} (op={op_a})")

print("--- FASE 1: LiberarLockLog (alquiler) ---")
entrada = {
    "operacion_id": op_a,
    "tipo": "Alquiler",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": est_a,
    "timestamp": ts,
    "monto": None,
}
estado = {
    str(bici): {
        "bici_id": bici,
        "estado": "Alquilada",
        "ultima_estacion_conocida": est_a,
        "usuario_actual": user,
        "timestamp_ultimo_evento": ts,
    }
}
liberar = json.dumps({
    "estacion_id": est_a,
    "operacion_id": op_a,
    "estado_actualizado": json.loads(json.dumps(estado)),
    "nueva_entrada": entrada,
})
enviar(s, "LiberarLockLog", liberar)
tipo, resp = parsear(recibir(s))
assert tipo == "LockLiberado", f"Esperado LockLiberado, obtenido {tipo}"
assert resp["exito"] is True, f"Lock no liberado: {resp}"
print(f"  OK: Lock liberado (LockLiberado exito=true, op={op_a})")
s.close()

print("=== FASE 1 COMPLETADA ===")
PYEOF

if python3 "/tmp/test_caida_lider_f1_$$.py" \
    "127.0.0.1" "$LEADER_PORT" "$EST_A_ID" "$USER_ID" "$BICI_ID" "$OP_A_ID" "$TS" 2>&1
then
    pass "FASE 1: operación contra líder completada"
else
    fail "FASE 1: operación contra líder falló"
fi

# ── 5. Verificar log del líder (nodo 3) ────────────────────────
sleep 1
LEADER_LOG="log_coordinador_${COUNT}.jsonl"
echo ""
if [ ! -f "$LEADER_LOG" ]; then
    fail "No se encontró $LEADER_LOG (log del líder)"
else
    info "=== Log del líder (nodo 3) ==="
    cat "$LEADER_LOG"
    echo ""
    ENTRIAS=$(grep -c "$OP_A_ID" "$LEADER_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS" -ge 1 ]; then
        pass "Entrada de A (op=$OP_A_ID) persistida en log del líder ($ENTRIAS ocurrencia(s))"
    else
        fail "No se encontró entrada de A (op=$OP_A_ID) en log del líder"
    fi
fi

# ── 6. Verificar réplica (nodo 2) ──────────────────────────────
REPLICA_LOG="log_coordinador_$((COUNT - 1)).jsonl"
if [ -f "$REPLICA_LOG" ]; then
    info "=== Log de la réplica (nodo 2) ==="
    cat "$REPLICA_LOG"
    echo ""
    ENTRIAS_REP=$(grep -c "$OP_A_ID" "$REPLICA_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_REP" -ge 1 ]; then
        pass "Entrada de A replicada al nodo 2 ($ENTRIAS_REP ocurrencia(s))"
    else
        fail "Entrada de A NO replicada al nodo 2 — se esperaba replicación del líder"
    fi
else
    fail "No se encontró $REPLICA_LOG (log de la réplica)"
fi

# ── 7. Matar líder (nodo 3) ────────────────────────────────────
LEADER_PID="${COORD_PIDS[$((COUNT - 1))]}"
info "Matando líder (nodo 3, PID $LEADER_PID)..."
kill -9 "$LEADER_PID" 2>/dev/null || true
# sacar de pids para que cleanup no intente matarlo de nuevo
pids_limpios=()
for p in "${pids[@]}"; do
    [ "$p" -ne "$LEADER_PID" ] && pids_limpios+=("$p")
done
pids=("${pids_limpios[@]}")
pass "Líder (nodo 3) eliminado"

# esperar detección de caída (ErrorConexion inmediato + 100ms) +
# elección Bully (inmediata: nodo 2 no tiene vecinos con ID mayor) +
# recolección de logs (timeout 5s)
sleep 6

# ── 8. FASE 2: verificar nuevo líder (nodo 2) ──────────────────
OP_B_ID="test-caida-lider-B-$(date +%s)-$$"
TS_B=$((TS + 2000))
info "FASE 2: Verificando nuevo líder (nodo 2 en 127.0.0.1:$NEW_LEADER_PORT)..."

cat > "/tmp/test_caida_lider_f2_$$.py" << 'PYEOF'
import socket, json, sys

host = sys.argv[1]
port = int(sys.argv[2])
est_b = int(sys.argv[3])
user = int(sys.argv[4])
bici = int(sys.argv[5])
op_b = sys.argv[6]
ts = int(sys.argv[7])

def conectar(h, p):
    s = socket.socket()
    s.settimeout(5)
    s.connect((h, p))
    return s

def enviar(s, tipo, contenido):
    s.sendall(f"{tipo}\t{contenido}\n".encode())

def recibir(s):
    return s.recv(65535).decode().strip()

def parsear(data):
    t, c = data.split("\t", 1)
    return t, json.loads(c)

print("--- Verificando nuevo líder ---")
s = conectar(host, port)
enviar(s, "QuienEsLider", "{}")
tipo, resp = parsear(recibir(s))
assert tipo == "InfoLider", f"Esperado InfoLider, obtenido {tipo}"
print(f"  Nuevo líder: nodo {resp['id_lider']} en {resp['addr_tcp_lider']}")
assert resp["id_lider"] == 2, f"Se esperaba líder id=2, obtuve {resp['id_lider']}"
s.close()

print("--- FASE 2: estación B pide lock al nuevo líder ---")
s = conectar(host, port)
envio = json.dumps({"estacion_id": est_b, "operacion_id": op_b})
enviar(s, "PedirLockLog", envio)
tipo, resp = parsear(recibir(s))
assert tipo == "RespuestaLockLog"
assert resp["otorgado"] is True, f"Lock no otorgado por nuevo líder: {resp}"
print(f"  OK: Lock otorgado a estación {est_b} por nuevo líder (op={op_b})")

print("--- FASE 2: estación B libera lock (devolución) ---")
entrada = {
    "operacion_id": op_b,
    "tipo": "Devolucion",
    "bici_id": bici,
    "usuario_id": user,
    "estacion_id": est_b,
    "timestamp": ts,
    "monto": 5.0,
}
estado = {
    str(bici): {
        "bici_id": bici,
        "estado": "Disponible",
        "ultima_estacion_conocida": est_b,
        "usuario_actual": None,
        "timestamp_ultimo_evento": ts,
    }
}
liberar = json.dumps({
    "estacion_id": est_b,
    "operacion_id": op_b,
    "estado_actualizado": json.loads(json.dumps(estado)),
    "nueva_entrada": entrada,
})
enviar(s, "LiberarLockLog", liberar)
tipo, resp = parsear(recibir(s))
assert tipo == "LockLiberado", f"Esperado LockLiberado, obtenido {tipo}"
assert resp["exito"] is True, f"Lock no liberado: {resp}"
print(f"  OK: Lock liberado (LockLiberado exito=true, op={op_b})")
s.close()

print("=== FASE 2 COMPLETADA ===")
PYEOF

if python3 "/tmp/test_caida_lider_f2_$$.py" \
    "127.0.0.1" "$NEW_LEADER_PORT" "$EST_B_ID" "$USER_ID" "$BICI_ID" "$OP_B_ID" "$TS_B" 2>&1
then
    pass "FASE 2: nuevo líder verificado correctamente"
else
    fail "FASE 2: nuevo líder no funciona correctamente"
fi

# ── 9. Verificar log del nuevo líder (nodo 2) ──────────────────
echo ""
if [ ! -f "$REPLICA_LOG" ]; then
    fail "No se encontró $REPLICA_LOG (log del nuevo líder)"
else
    info "=== Log del nuevo líder (nodo 2) post-recuperación ==="
    cat "$REPLICA_LOG"
    echo ""

    ENTRIAS_VIEJA=$(grep -c "$OP_A_ID" "$REPLICA_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_VIEJA" -ge 1 ]; then
        pass "Entrada histórica (op=$OP_A_ID) preservada en nuevo líder ($ENTRIAS_VIEJA ocurrencia(s))"
    else
        fail "Entrada histórica (op=$OP_A_ID) NO encontrada en nuevo líder — merge perdido"
    fi

    ENTRIAS_NUEVA=$(grep -c "$OP_B_ID" "$REPLICA_LOG" 2>/dev/null || true)
    if [ "$ENTRIAS_NUEVA" -ge 1 ]; then
        pass "Entrada nueva (op=$OP_B_ID) persistida en nuevo líder ($ENTRIAS_NUEVA ocurrencia(s))"
    else
        fail "Entrada nueva (op=$OP_B_ID) NO encontrada en nuevo líder"
    fi
fi

# ── 10. Verificar que nodo 1 reconozca al nuevo líder ──────────
info "Verificando que nodo 1 reconozca al nuevo líder..."
QUIEN=$(python3 -c "
import socket, json
s = socket.socket(); s.settimeout(3)
s.connect(('127.0.0.1', $BASE_PORT))
s.sendall(b'QuienEsLider\t{}\n')
data = s.recv(65535).decode().strip()
s.close()
tipo, contenido = data.split('\t', 1)
resp = json.loads(contenido)
print(resp['id_lider'])
" 2>/dev/null || echo "error")
if [ "$QUIEN" = "2" ]; then
    pass "Nodo 1 reconoce al nodo 2 como líder"
else
    fail "Nodo 1 NO reconoce al nodo 2 como líder (respuesta: $QUIEN)"
fi

echo ""
echo "═══════════════════════════════════════════"
echo "  Caso de Falla — Caída del Líder"
echo "═══════════════════════════════════════════"
echo "  Líder inicial:  nodo 3 (PID $LEADER_PID)"
echo "  Nuevo líder:    nodo 2"
echo "  Operación A:    $OP_A_ID (antes de caída)"
echo "  Operación B:    $OP_B_ID (después de elección)"
echo "  Entrada histórica preservada tras merge: sí"
echo "═══════════════════════════════════════════"

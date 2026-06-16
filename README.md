# Trabajo Práctico — Programación Concurrente
## Sistema de Alquiler de Bicicletas Distribuido

## Integrantes

| Integrante | Padrón |
|------------|--------|
| Juana Segura| 111805|
| Diego Cortez| 111753|
| Felipe Fialayre|112202|

> Disclaimer: No nos quedó claro si esperaban para esta entrega recibir el README sin actualizar de la primera entrega con sección de cambios o un README coherente con la implementación que presentamos y una sección de cambios. Ante la duda el README representa el estado actual del proyecto incorporando a su vez la sección de cambios al final. De necesitarse la versión sin actualizar, siempre se puede volver a la rama de la primera entrega.

## Cómo ejecutar

Todos los scripts están en `rousters/scripts/` y deben ejecutarse desde `rousters/`.

```
cd rousters
```

La variable de entorno `HOST` se usa en todas las direcciones IP por defecto. Si no se setea, se autodetecta la IP de la LAN.

---

### Demo completa (todo en una máquina)

Levanta todos los componentes automáticamente en una sola terminal:

```bash
./scripts/run_demo.sh
```

Args opcionales: `[pagos_addr] [coord_base_port] [coord_count] [est_slots] [est_base_port] [est_count] [app_user_id]`

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `pagos_addr` | `${HOST}:6000` | Dirección del banco |
| `coord_base_port` | `9001` | Puerto inicial para N coordinadores |
| `coord_count` | `4` | Cantidad de coordinadores |
| `est_slots` | `10` | Slots por estación |
| `est_base_port` | `7001` | Puerto inicial para M estaciones |
| `est_count` | `3` | Cantidad de estaciones |
| `app_user_id` | `1` | ID del usuario |

---

### Componentes individuales

#### 1. Banco (ProcesadorPagos)

```bash
./scripts/run_banco.sh [bind_addr]
```

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `bind_addr` | `${HOST}:6000` | Dirección TCP de escucha |

#### 2. Coordinadores

**Un solo coordinador:**

```bash
./scripts/run_coordinador.sh <id> <bind_addr> <vecinos>
```

| Argumento | Descripción |
|-----------|-------------|
| `id` | Identificador numérico del nodo |
| `bind_addr` | Dirección TCP de escucha (ej: `127.0.0.1:9001`) |
| `vecinos` | Lista separada por comas de `id:addr` (ej: `"2:127.0.0.1:9002,3:127.0.0.1:9003"`) |

**Múltiples coordinadores en localhost** (abre una pestaña de terminal por nodo):

```bash
./scripts/run_coordinadores.sh [base_port] [count]
```

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `base_port` | `9001` | Puerto base; cada coordinador usa `base_port + i` |
| `count` | `4` | Cantidad de coordinadores |

Ejemplo: `./scripts/run_coordinadores.sh 9001 3` levanta 3 coordinadores en 9001, 9002, 9003.

#### 3. Estaciones

**Una estación:**

```bash
./scripts/run_estacion.sh <id> <slots> <bind_addr> <lat> <lng> [coordinadores] [banco_addr]
```

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `id` | — | ID de la estación |
| `slots` | — | Cantidad de slots (10–20) |
| `bind_addr` | — | Dirección TCP de escucha |
| `lat` | — | Latitud |
| `lng` | — | Longitud |
| `coordinadores` | `${HOST}:9001,...` | Lista de direcciones del clúster coordinador |
| `banco_addr` | `${HOST}:6000` | Dirección del banco |

Si se pasan menos de 5 argumentos, el script corre en modo interactivo pidiendo los datos.

**Múltiples estaciones en localhost** (abre una pestaña de terminal por estación):

```bash
./scripts/run_estaciones.sh [slots] [coordinadores] [banco_addr] [base_port] [count]
```

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `slots` | `10` | Slots por estación |
| `coordinadores` | `${HOST}:9001,...` | Lista de coordinadores |
| `banco_addr` | `${HOST}:6000` | Dirección del banco |
| `base_port` | `7001` | Puerto base |
| `count` | `3` | Cantidad de estaciones |

Cada estación tiene coordenadas fijas según su puerto: 7001→(0.01,0.01), 7002→(0.02,0.02), etc.

#### 4. AppUsuario

```bash
./scripts/run_app_usuario.sh [user_id] [coordinadores]
```

| Argumento | Default | Descripción |
|-----------|---------|-------------|
| `user_id` | `1` | ID del usuario |
| `coordinadores` | `${HOST}:9001,...` | Lista de direcciones del clúster coordinador |

---

### Ejemplo de sesión local (paso a paso)

```bash
# Terminal 1: Banco
./scripts/run_banco.sh

# Terminal 2: 4 coordinadores (se abre una pestaña por cada uno)
./scripts/run_coordinadores.sh

# Terminal 3: 3 estaciones (se abre una pestaña por cada una)
./scripts/run_estaciones.sh

# Terminal 4: App de usuario
./scripts/run_app_usuario.sh
```

---

### Logging

```bash
RUST_LOG=debug ./target/release/nodo_coordinador ...
```



# Diseño planteado

El sistema modela una red de estaciones de bicicletas distribuidas a lo largo de una ciudad. Cada estación opera de forma autónoma y puede funcionar en modo desconectado. Los usuarios interactúan con las estaciones a través de una app simulada mediante un proceso. El cobro a los usuarios se realiza contra un procesador de pagos externo simulado.

El diseño utiliza principalmente dos herramientas de concurrencia distribuida:

- **Algoritmo Bully** para la elección del nodo líder dentro del clúster de coordinadores.
- **Exclusión mutua distribuida centralizada** sobre el log global de operaciones: el líder del clúster actúa como árbitro de un lock único, y las estaciones piden el lock para poder leer-modificar-escribir el estado global.

A continuación se desarrolla en profundidad el diseño propuesto

## Actores y Procesos

El sistema presenta los siguientes procesos independientes:

- **Proceso `Estacion`**: uno por cada estación física. Contiene actores internos: `EstacionActor`, `SlotActor`, `AdministradorRed`.
- **Proceso `AppUsuario`**: simula la app móvil de un usuario. Se conecta por TCP al NodoCoordinador líder.
- **Proceso `NodoCoordinador`**: clúster de nodos que mantienen el log global de operaciones del sistema. Se ejecutan múltiples instancias y eligen líder por Bully. La fachada `NodoCoordinador` se ocupa del liderazgo (Bully, heartbeats, réplica) y delega el resto en sub-actores internos: `GestorLog`, `GestorRegistro` y `GestorConsultasApp`.
- **Proceso `ProcesadorPagos`**: servicio único que simula el banco/procesador de tarjetas. Recibe pedidos de pre-autorización y cobro desde las estaciones y responde con el resultado (mock que siempre aprueba).


## Configuración Inicial y Descubrimiento

Cada proceso recibe por argumento la información mínima que necesita para empezar a operar. El resto se descubre dinámicamente durante la ejecución del programa.

### Qué conoce cada proceso al arrancar

| Proceso | Argumentos |
|---------|------------|
| `NodoCoordinador` | su `id`, su dirección TCP de escucha, lista de direcciones TCP de los otros coordinadores |
| `ProcesadorPagos` | su dirección TCP de escucha |
| `Estacion` | su `id`, cantidad de slots, coordenadas, dirección TCP de escucha, lista de direcciones TCP del clúster coordinador, dirección TCP del banco |
| `AppUsuario` | su `usuario_id`, lista de direcciones TCP del clúster coordinador |

### Descubrimiento del líder del clúster coordinador

Las estaciones reciben por argumento la lista completa de coordinadores, pero no saben de antemano cuál es el líder (puede cambiar por Bully). El flujo es:

1. Al arrancar, la estación se conecta al primer coordinador de la lista y envía `QuienEsLider`.
2. Cualquier nodo del clúster (sea líder o no) responde con `InfoLider { id_lider, addr_tcp_lider }`.
3. Si ese nodo no responde, la estación prueba con el siguiente de la lista hasta encontrar uno vivo.
4. La estación establece conexión TCP persistente con el líder.
5. Si más tarde el líder cae, la estación detecta el error TCP en su conexión persistente y repite los pasos 1–4 hasta encontrar un coordinador vivo que le informe quién es el nuevo líder.

### Descubrimiento de vecinos vía el coordinador

Cuando una estación arranca, se conecta al líder del clúster y le envía un mensaje `RegistrarEstacion` con su `id`, `coordenadas` y `addr_tcp`. El líder, que mantiene un mapa de todas las estaciones registradas con sus coordenadas, calcula cuáles son vecinas de la nueva (dentro del radio configurado) y les envía un `NuevaEstacionVecina` a cada una. Así cada estación solo conoce a sus vecinas reales sin necesidad de un broadcast a toda la red.

```rust
// De Estacion → Lider: al arrancar
struct RegistrarEstacion {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

// De Lider → estaciones vecinas ya registradas
struct NuevaEstacionVecina {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

// De Lider → estación recién registrada: lista de vecinas ya existentes
struct VecinasExistentes {
    vecinas: Vec<InfoEstacion>,
}
```

En lugar de un broadcast periódico, cada estación notifica su estado al coordinador únicamente cuando ocurre un evento relevante (alquiler, devolución, cambio de disponibilidad). El coordinador mantiene un caché del estado de todas las estaciones y responde directamente las consultas de disponibilidad de los clientes, sin necesidad de repreguntar a las estaciones en cada consulta. Esto reduce drásticamente la cantidad de mensajes en la red.

```rust
// De Estacion → Lider: notificación de cambio de estado (event-driven)
struct NotificarEstadoEstacion {
    estacion_id: u32,
    slots_libres: u32,
    slots_ocupados: u32,
    timestamp: u64,
}
```

### Consulta de disponibilidad desde la app vía el líder

La `AppUsuario` no conoce las IPs de las estaciones. Cuando quiere saber qué estaciones cercanas tienen bicis disponibles, le pregunta directamente al líder del clúster (que ya conoce las coordenadas de todas las estaciones registradas).

```rust
// De AppUsuario → Lider
struct ConsultarDisponibilidadCercana {
    usuario_id: u32,
    coordenadas: Coordenadas,
    radio_km: f64,
}

// De Lider → AppUsuario
struct RespuestaDisponibilidadCercana {
    estaciones: Vec<InfoEstacionDisponibilidad>,
}

struct InfoEstacionDisponibilidad {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,        // para que el usuario pueda conectarse luego directamente
    slots_libres: u32,
    slots_ocupados: u32,
}
```

**Flujo:**

1. La app envía `ConsultarDisponibilidadCercana` al líder con sus coordenadas y radio.
2. El líder filtra las estaciones dentro del radio consultando su caché local (`cache_estado_estaciones`), que se actualiza ante cada evento notificado por las estaciones. No repregunta a las estaciones en tiempo de consulta.
3. El líder responde inmediatamente a la app con la lista de estaciones cercanas y su disponibilidad cacheada, incluyendo la `addr_tcp` de cada una.
4. A partir de ese punto, la app puede conectarse directamente a la estación elegida por TCP para alquilar o devolver.

Si el líder no está disponible, la app aplica el mismo mecanismo de descubrimiento del líder que las estaciones: prueba cada nodo del clúster hasta encontrar uno vivo que le informe quién es el líder actual.

---

### Entidad: `Estacion`

#### Finalidad general

Gestiona los slots físicos de bicicletas. Acepta alquileres y devoluciones, opera en modo offline cuando pierde conectividad, y es la "dueña" de cada bicicleta que despacha hasta que recibe confirmación de devolución. Para registrar cualquier operación en el log global, pide el lock al líder del clúster coordinador.

#### Estado interno

```rust
struct Estacion {
    id: u32,
    coordenadas: Coordenadas,
    slots: Vec<Addr<SlotActor>>,           // actores de cada slot (10-20)
    estado_slots: Vec<EstadoSlot>,         // Libre | Ocupado(bici_id)
    bicicletas_prestadas: HashMap<u32, InfoPrestamo>, // bici_id -> info
    addr_admin_red: Addr<AdministradorRed>,
    addr_procesador_pagos: String,         // TCP addr del ProcesadorPagos
}

struct Coordenadas {
    latitud: f64,
    longitud: f64,
}

struct InfoPrestamo {
    usuario_id: u32,
    timestamp_inicio: u64,
    estacion_origen_id: u32,
    monto_preautorizado: f64,
    transaccion_id: String,
}

struct InfoEstacion {
    id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

enum EstadoSlot {
    Libre,
    Ocupado(u32), // bici_id
}
```

#### Mensajes que recibe

```rust
// De AppUsuario: solicitud de alquiler
// El usuario solo especifica en qué slot está parado.
// La estación resuelve qué bici hay ahí consultando su estado_slots local.
struct SolicitarAlquiler {
    usuario_id: u32,
    slot_id: u32,
}

// De AppUsuario: solicitud de devolución
struct SolicitarDevolucion {
    usuario_id: u32,
    bici_id: u32,
    slot_id: u32,
}

// De NodoCoordinador (líder): pedido de estado para responder consultas de la app.
// La estación responde con su propio estado de slots.
struct ConsultarEstado {
    consulta_id: u32,    // permite correlacionar la respuesta
}

// De otra Estacion (origen): confirmar que la bicicleta fue devuelta
struct ConfirmarDevolucion {
    bici_id: u32,
    estacion_destino_id: u32,
    timestamp_devolucion: u64,
    monto_final: f64,
}

// De AdministradorRed: resultado de pedido de lock o de operación al líder
struct ResultadoOperacionLog {
    operacion_id: u32,
    exito: bool,
}

```

**Reacción ante cada mensaje:**

- `SolicitarAlquiler`: consulta `estado_slots[slot_id]` para resolver qué bici hay en ese slot. Si el slot está `Libre`, responde error a la app. Si está `Ocupado(bici_id)`, le pide a `AdministradorRed` que propague el evento al log global: pre-autorizar el pago al banco, tomar el lock, modificar el snapshot (`bici_id → Alquilada`) y liberar el lock con la entrada de alquiler. Luego marca el slot como `Libre`, registra el préstamo en `bicicletas_prestadas`, notifica al coordinador el nuevo estado de slots vía `NotificarEstadoEstacion`, y responde a la app con la `bici_id` asignada. En modo offline (sin coordinador), el alquiler se otorga igualmente (la validación local basta) y la operación se encola en `AdministradorRed` para registrarla al reconectarse.
- `SolicitarDevolucion`: asegura la bici en el slot. Si no hay slots disponibles, notifica con un error. De lo contrario, pide el lock del log al coordinador, registra la devolución en el log (con timestamp), y notifica al coordinador el nuevo estado de slots vía `NotificarEstadoEstacion`. El coordinador calcula el monto directamente desde el log: `monto = tarifa_por_minuto × (timestamp_devolucion − timestamp_alquiler)`. Luego envía `CobrarPago` al banco con ese monto y libera el lock.

#### Mensajes que envía

```rust
// Hacia ProcesadorPagos: pre-autorizar monto de seguridad al inicio del alquiler
struct PreautorizarPago {
    transaccion_id: String,
    usuario_id: u32,
    bici_id: u32,
    estacion_origen_id: u32,
    monto: f64,
}

// Hacia ProcesadorPagos: cobrar monto final al confirmar devolución
struct CobrarPago {
    transaccion_id: String,
    monto_final: f64,
    estacion_destino_id: u32,
    timestamp_devolucion: u64,
}

// Hacia ProcesadorPagos: cancelar pre-autorización (alquiler abortado)
struct CancelarPago {
    transaccion_id: String,
}

// Hacia NodoCoordinador (líder): notificar cambio de estado (event-driven)
struct NotificarEstadoEstacion {
    estacion_id: u32,
    slots_libres: u32,
    slots_ocupados: u32,
    timestamp: u64,
}

// Hacia NodoCoordinador (líder): pedir el lock del log
struct PedirLockLog {
    estacion_id: u32,
    operacion_id: u32,
}

// Hacia NodoCoordinador (líder): liberar el lock devolviendo el estado y la nueva entrada
struct LiberarLockLog {
    estacion_id: u32,
    operacion_id: u32,
    estado_actualizado: HashMap<u32, EstadoBici>,
    nueva_entrada: EntradaLog,
}

// Hacia NodoCoordinador (líder): registrarse al arrancar
struct RegistrarEstacion {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

// Hacia AppUsuario: respuesta a alquiler/devolución
// En el alquiler, bici_id le dice al usuario qué bici se le asignó
// (necesario para la devolución posterior).
struct RespuestaOperacion {
    exito: bool,
    mensaje: String,
    bici_id: Option<u32>,         // solo en alquiler
    transaccion_id: Option<String>, // solo en alquiler
    monto: Option<f64>,           // solo en devolución
    addr_tcp_estacion: Option<String>, // addr de la estación para la conexión directa de la app
}
```

#### Protocolos de transporte y aplicación

- **TCP** para toda comunicación punto a punto (estación↔coordinador, estación↔banco, estación↔app).

#### Casos de interés

**Caso feliz — Alquiler:**
1. `AppUsuario` se conecta por TCP a la estación cercana y envía `SolicitarAlquiler { usuario_id, slot_id }`.
2. La estación consulta `estado_slots[slot_id]` y obtiene la `bici_id` que hay físicamente en ese slot. Si el slot está `Libre`, responde error y termina.
3. `AdministradorRed` envía `PreautorizarPago` al banco; recibe `RespuestaPago { exito: true }`.
4. `AdministradorRed` envía `PedirLockLog` al líder del clúster.
5. El líder responde `RespuestaLockLog { estado_actual }` con el snapshot de `EstadoBici` de todas las bicicletas.
6. La estación modifica el snapshot: `estado_actual[bici_id] = Alquilada { usuario_actual: ... }`.
7. Envía `LiberarLockLog { estado_actualizado, nueva_entrada: EntradaLog::Alquiler { ... } }`.
8. Marca el slot como `Libre`, registra el préstamo, responde `RespuestaOperacion { exito: true, bici_id: Some(bici_id), transaccion_id: Some(...) }` al usuario.

**Caso borde — Dos usuarios intentan alquilar una bici simultáneamente:**

Este flujo es **asincrónico**: ambas estaciones mandan `PedirLockLog` al coordinador en paralelo, sin saber una de la otra. El coordinador, como actor que procesa los mensajes de a uno, le otorga el lock a la primera solicitud que llega y encola la segunda. La segunda queda bloqueada esperando hasta que le toca su turno:

1. Usuarios A y B envían `SolicitarAlquiler` para una bici casi al mismo tiempo.
2. Ambas estaciones envían `PedirLockLog` al líder de forma independiente y en paralelo.
3. El líder otorga el lock a la primera solicitud que llega (A) y encola a B sin responderle aún.
4. A completa su alquiler y libera el lock con el snapshot actualizado.
5. El líder atiende a B: le envía `RespuestaLockLog` con el snapshot ya modificado por A.
6. B trabaja con el snapshot actualizado y puede detectar que la bici ya fue alquilada, respondiendo error a su usuario.

**Caso feliz — Devolución:**
1. Usuario llega a estación destino con la bici.
2. `AppUsuario` envía `SolicitarDevolucion`.
3. Estación destino asegura la bici en el slot. Si no hay slots disponibles, responde error.
4. La estación toma el lock del log y registra la devolución con su timestamp.
5. El coordinador calcula el monto directamente desde el log: `monto = tarifa_por_minuto × (timestamp_devolucion − timestamp_alquiler)`.
6. La estación envía `CobrarPago` al banco con el monto calculado y libera el lock con la entrada de devolución.
7. La estación envía `NotificarEstadoEstacion` al coordinador para actualizar el caché.

**Caso de falla — Estación sin conectividad al coordinador:**
1. Una estación pierde la conexión TCP con el líder.
2. Llega `SolicitarAlquiler` de un usuario.
3. La estación valida el slot localmente y permite el alquiler sin tomar lock.
4. `AdministradorRed` persiste la operación en `log_estacion_{id}.jsonl` con estado `Pendiente`.
5. Al recuperar conectividad, `AdministradorRed` toma el lock y replica las entradas pendientes en orden. El coordinador descarta duplicados por `operacion_id`.

**Caso de falla — Banco inalcanzable al momento del cobro:**
1. La estación toma el lock pero el `ProcesadorPagos` no responde.
2. La estación libera el lock con la entrada de la operación marcada como `cobro_pendiente: true`.
3. La estación encola el `CobrarPago` en su cola interna y cuando otra operación (hacia el banco) sea requerida las encoladas también se enviarán. Este proceso se repite hasta que una operación muestre que la conexión con el banco es posible.

---

### Entidad: `SlotActor`

#### Finalidad general

Actor interno de la estación. Representa un slot físico. Detecta aproximación de bicicletas (simulado por input de consola), las asegura o libera.

#### Estado interno

```rust
struct SlotActor {
    slot_id: u32,
    estado: EstadoSlot,
    addr_estacion: Addr<EstacionActor>,
}
```

#### Mensajes que recibe

```rust
// De consola/simulación: bicicleta detectada acercándose
struct BicicletaDetectada {
    bici_id: u32,
}

// De EstacionActor: orden de liberar la bici (alquiler)
struct LiberarSlot {
    bici_id: u32,
}

// De EstacionActor: orden de asegurar una bici (devolución)
struct AsegurarSlot {
    bici_id: u32,
}
```

#### Mensajes que envía

```rust
// Hacia EstacionActor: bici lista para ser reclamada
struct SlotListo {
    slot_id: u32,
    bici_id: u32,
}

// Hacia EstacionActor: slot liberado exitosamente
struct SlotLiberado {
    slot_id: u32,
}
```

---

### Entidad: `AdministradorRed`

#### Finalidad general

Actor interno de la estación. Gestiona toda comunicación con el clúster coordinador y con el banco. Implementa Store and Forward: persiste operaciones en disco y las reenvía cuando la red se recupera. Es el único actor que pide y libera locks del log.

#### Estado interno

```rust
struct AdministradorRed {
    addr_estacion: Addr<EstacionActor>,
    addr_lider: Option<String>,                    // TCP addr del líder actual
    addr_banco: String,
    cola_pendientes: VecDeque<OperacionPendiente>, // operaciones aún no logueadas
    cola_cobros: VecDeque<CobroPendiente>,         // cobros aún no enviados al banco
    conectado_coordinador: bool,
    conectado_banco: bool,
}

struct OperacionPendiente {
    operacion_id: u32,
    nueva_entrada: EntradaLog,
    reintentos: u32,
}

struct CobroPendiente {
    transaccion_id: String,
    monto_final: f64,
    reintentos: u32,
}
```

#### Comportamiento

- Cuando `EstacionActor` solicita registrar una operación: si hay conexión, envía `PedirLockLog`, espera la respuesta, libera con la entrada y la actualización de estado. Si no hay conexión (y no se trata de un cambio de líder sino que ningún coordinador responde), persiste en `log_estacion_{id}.jsonl` como `Pendiente` y notifica al `EstacionActor` para que continúe en modo offline.
- Ante error TCP al coordinador: marca `conectado_coordinador = false`, encola.
- Al detectar reconexión (al intentar enviar una operación ingresante): reenvía toda la cola pendiente en orden. Cada operación es única gracias al `operacion_id` único (`"{bici_id}-{usuario_id}-{timestamp}"`).
- Manejo del banco: lo mismo pero independiente. Si el banco no responde, la operación se loguea igual y el cobro queda en `cola_cobros` para reintento.

---

### Entidad: `AppUsuario`

#### Finalidad general

Simula la app móvil del usuario. Se ejecuta como proceso independiente. Permite al usuario consultar estaciones cercanas, alquilar y devolver bicicletas.

#### Estado interno

```rust
struct AppUsuario {
    usuario_id: u32,
    coordenadas: Coordenadas,
    nodos_coordinador: Vec<String>,           // direcciones TCP del clúster (por argumento)
    addr_lider_actual: Option<String>,        // descubierto vía QuienEsLider
    prestamo_activo: Option<PrestamoActivo>,
}

struct PrestamoActivo {
    bici_id: u32,             // viene en la RespuestaOperacion del alquiler;
                              // el usuario no lo conoce de antemano
    estacion_origen_id: u32,
    addr_tcp_origen: String,
    timestamp_inicio: u64,
    transaccion_id: String,
}
```

#### Mensajes que envía

```rust
// Hacia NodoCoordinador (líder): consultar estaciones cercanas con disponibilidad
struct ConsultarDisponibilidadCercana {
    usuario_id: u32,
    coordenadas: Coordenadas,
    radio_km: f64,
}

// Hacia Estacion: solicitar alquiler (una vez que conoce la addr_tcp de la estación)
struct SolicitarAlquiler { ... }

// Hacia Estacion: solicitar devolución
struct SolicitarDevolucion { ... }
```

#### Protocolos

- TCP para comunicación tanto con el clúster coordinador (consulta de disponibilidad) como con las estaciones (alquiler y devolución).

---

### Entidad: `ProcesadorPagos`

#### Finalidad general

Servicio centralizado que simula un procesador de pagos / banco externo. Las estaciones le hablan para dos operaciones: **pre-autorizar** un monto al momento del alquiler (reservar fondos en la tarjeta del usuario) y **cobrar** el monto final al momento de la devolución. Es un **mock**: siempre aprueba. Mantiene un registro de todas las transacciones para trazabilidad.

Se ejecuta como un proceso único y separado. Las estaciones conocen su dirección TCP por argumento al arrancar.

#### Estado interno

```rust
struct ProcesadorPagos {
    addr_tcp: String,
    transacciones: HashMap<String, Transaccion>, // transaccion_id -> transaccion
}

struct Transaccion {
    transaccion_id: String,       // "{usuario_id}-{bici_id}-{timestamp_inicio}"
    usuario_id: u32,
    bici_id: u32,
    estacion_origen_id: u32,
    monto_preautorizado: f64,
    estado: EstadoTransaccion,
    timestamp_preautorizacion: u64,
    monto_cobrado: Option<f64>,
    timestamp_cobro: Option<u64>,
}

enum EstadoTransaccion {
    Preautorizada,
    Cobrada,
    Cancelada,
}
```

#### Mensajes que recibe

```rust
struct PreautorizarPago { ... } // (ver Estacion)
struct CobrarPago { ... }       // (ver Estacion)
struct CancelarPago { ... }     // (ver Estacion)
```

**Reacción ante cada mensaje:**

- `PreautorizarPago`: si el `transaccion_id` ya existe, responde éxito sin duplicar. Si no, registra la transacción en estado `Preautorizada` y responde éxito. Mock: siempre aprueba.
- `CobrarPago`: busca la transacción. Si ya está `Cobrada`, responde éxito. Si está `Preautorizada`, actualiza el monto final, cambia el estado a `Cobrada` y responde (siempre) éxito.
- `CancelarPago`: cambia el estado a `Cancelada`. Simula la liberación de los fondos retenidos.

#### Mensajes que envía

```rust
struct RespuestaPago {
    transaccion_id: String,
    exito: bool,
    mensaje: String,
}
```

#### Protocolos

- **TCP** para toda comunicación con las estaciones.

#### Casos de interés

**Caso feliz:** alquiler ⇒ `PreautorizarPago` (mock aprueba) ⇒ uso de la bici ⇒ devolución ⇒ `CobrarPago` con monto final (mock aprueba).

**Caso de falla — Banco inalcanzable:** la estación no puede contactar al banco. `AdministradorRed` encola el `CobrarPago` en `cola_cobros`. Al reconectarse, reenvía;

---

### Entidad: `NodoCoordinador`

#### Finalidad general

Nodo del clúster responsable del **log global de operaciones** del sistema. Cuando es **líder**, actúa además como **árbitro del lock distribuido** sobre el log, mantiene el registro de estaciones y atiende consultas de disponibilidad de las apps.

El clúster es tolerante a fallos: si el líder cae, los nodos restantes eligen uno nuevo por Bully. Cada nodo persiste su propio log; el nuevo líder reconstruye el estado pidiéndole el log a todos y haciendo merge por `operacion_id`.

#### Composición en sub-actores

Como el coordinador acumula varias responsabilidades distintas, internamente se descompone en sub-actores con dominios bien delimitados. El `NodoCoordinador` actúa como **fachada**: recibe los mensajes entrantes por TCP y los redirige al sub-actor correspondiente. Además, la **propia fachada se ocupa del liderazgo del clúster** (algoritmo Bully, heartbeats, designación y sincronización con la réplica)

| Componente | Responsabilidad | Mensajes que maneja |
|-----------|-----------------|---------------------|
| `NodoCoordinador` (fachada) | Identidad de líder, Bully, heartbeats, designación y sync con la réplica | `Eleccion`, `OkBully`, `Coordinador`, `QuienEsLider`, `Ping`/`Pong`, `Identificacion`, `ReplicarEntrada` |
| `GestorLog` | Lock distribuido + log de operaciones + `estado_bicicletas` | `PedirLockLog`, `LiberarLockLog`, timeout de locks huérfanos, persistencia a disco, `PedirLogCompleto` |
| `GestorRegistro` | Mapa de estaciones registradas y caché de estado de slots | `RegistrarEstacion`, `NotificarEstadoEstacion`, respuesta a consultas de disponibilidad por radio |
| `GestorConsultasApp` | Atender pedidos de disponibilidad de la app | `ConsultarDisponibilidadCercana`, respuesta directa desde caché del `GestorRegistro` |

Los sub-actores se comunican entre sí por mensajes (por ejemplo, `GestorConsultasApp` le pide a `GestorRegistro` la lista de estaciones en un radio dado).

#### Estado interno

```rust
struct NodoCoordinador {
    id: u32,
    bind_addr: String,
    nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>, // conexiones TCP activas a otros nodos

    // Liderazgo: la fachada arbitra Bully y designa la réplica
    rol: RolNodo,
    id_lider: Option<u32>,
    addr_lider: Option<String>,
    id_replica: Option<u32>,
    addr_replica: Option<String>,
    en_eleccion: bool,

    // Sub-actores (todos viven en el mismo proceso)
    gestor_log: Addr<GestorLog>,
    gestor_registro: Addr<GestorRegistro>,
    gestor_consultas_app: Addr<GestorConsultasApp>,
}

struct GestorLog {
    // Persistido a disco continuamente
    log_operaciones: Vec<EntradaLog>,            // historial completo de eventos
    estado_bicicletas: HashMap<u32, EstadoBici>, // snapshot derivado del log

    // Solo activos cuando este nodo es líder
    lock_holder: Option<LockHolder>,
    cola_espera: VecDeque<EnEspera>,

    persistencia: Persistencia,                  // escritura JSONL idempotente
}

struct GestorRegistro {
    estaciones_registradas: HashMap<u32, InfoEstacionRegistrada>,
    cache_estado_estaciones: HashMap<u32, EstadoSlotsEstacion>, // actualizado por NotificarEstadoEstacion
    radio_vecindad_km: f64,
}

struct GestorConsultasApp {
    addr_gestor_registro: Addr<GestorRegistro>,
}

struct InfoEstacionRegistrada {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

enum RolNodo {
    Lider,
    Replica,  // mantiene una copia del log para recuperación ante caída del líder
    Normal,
}

struct LockHolder {
    estacion_id: u32,
    operacion_id: String,
    timestamp_otorgado: u64,
}

struct EnEspera {
    estacion_id: u32,
    operacion_id: String,
    addr_tcp_estacion: String,
}

struct EntradaLog {
    operacion_id: String,
    tipo: TipoEvento,
    bici_id: u32,
    usuario_id: u32,
    estacion_id: u32,
    timestamp: u64,
    monto: Option<f64>,
}

enum TipoEvento {
    Alquiler,
    Devolucion,
    RoboDetectado,
}

struct EstadoBici {
    bici_id: u32,
    estado: EstadoBicicleta,
    ultima_estacion_conocida: u32,
    usuario_actual: Option<u32>,
    timestamp_ultimo_evento: u64,
}

enum EstadoBicicleta {
    Disponible,
    Alquilada,
    PosibleRobo,   // no devuelta en 8hs
}

struct InfoNodo {
    id: u32,
    addr_tcp: String,
}
```

#### Mensajes que recibe

```rust
// De Estacion: pedir el lock del log
struct PedirLockLog {
    estacion_id: u32,
    operacion_id: String,
}

// De Estacion: liberar el lock devolviendo estado actualizado y nueva entrada
struct LiberarLockLog {
    estacion_id: u32,
    operacion_id: String,
    estado_actualizado: HashMap<u32, EstadoBici>,
    nueva_entrada: EntradaLog,
}

// De Estacion al arrancar: registrarse en el coordinador
struct RegistrarEstacion {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
}

// De Estacion: notificación event-driven de cambio de estado de slots
struct NotificarEstadoEstacion {
    estacion_id: u32,
    slots_libres: u32,
    slots_ocupados: u32,
    timestamp: u64,
}

// De AppUsuario: consultar estaciones cercanas con disponibilidad
struct ConsultarDisponibilidadCercana {
    usuario_id: u32,
    coordenadas: Coordenadas,
    radio_km: f64,
}

// De cualquier proceso: consulta de quién es el líder
struct QuienEsLider {}

// Del algoritmo Bully
struct Eleccion { id_nodo: u32 }
struct OkBully { id: u32 }     // incluye el id del remitente para identificar la respuesta
struct Coordinador {
    id_lider: u32,
    addr_tcp: String,
    id_replica: Option<u32>,       // réplica designada por el nuevo líder
    addr_replica: Option<String>,
}

// Identificación entre nodos al establecer la conexión TCP (se transmite como InfoNodo)
struct Identificacion {
    id: u32,
    addr_tcp: String,
}

// Heartbeat entre nodos para detectar la caída del líder
struct Ping { id: u32 }
struct Pong { id: u32 }

// Del líder hacia la réplica: replica cada entrada nueva del log
struct ReplicarEntrada {
    entrada: EntradaLog,
}

// De un nuevo líder al recuperar estado tras Bully
struct PedirLogCompleto {}

// Consulta de estado de bicicletas (auditoría/administración)
struct ConsultarEstadoBicis {
    filtro: Option<EstadoBicicleta>,
}
```

#### Mensajes que envía

```rust
// Respuesta al pedido de lock: incluye el snapshot del estado
struct RespuestaLockLog {
    operacion_id: String,
    otorgado: bool,                              // true cuando llega su turno
    estado_actual: HashMap<u32, EstadoBici>,
}

// Confirmación al liberar el lock
struct LockLiberado {
    operacion_id: String,
    exito: bool,
}

// Respuesta a QuienEsLider
struct InfoLider {
    id_lider: u32,
    addr_tcp_lider: String,
}

// Respuesta a PedirLogCompleto (para Bully)
struct LogCompleto {
    entradas: Vec<EntradaLog>,
}

// Hacia todos los nodos: anuncio de nuevo líder
struct Coordinador { ... }

// Respuesta a consulta de bicicletas
struct RespuestaEstadoBicis {
    bicicletas: Vec<EstadoBici>,
}

// Respuesta a ConsultarDisponibilidadCercana (hacia AppUsuario)
struct RespuestaDisponibilidadCercana {
    estaciones: Vec<InfoEstacionDisponibilidad>,
}

struct InfoEstacionDisponibilidad {
    estacion_id: u32,
    coordenadas: Coordenadas,
    addr_tcp: String,
    slots_libres: u32,
    slots_ocupados: u32,
}
```

#### Comportamiento del `GestorLog` (solo cuando rol == Lider)

- Al recibir `PedirLockLog`:
  - Si `lock_holder == None`, otorga inmediatamente: setea `lock_holder = Some(...)` y responde `RespuestaLockLog { otorgado: true, estado_actual }`.
  - Si ya hay holder, encola en `cola_espera`. No responde aún.
- Al recibir `LiberarLockLog`:
  - Valida que `lock_holder.operacion_id` coincida (descarta mensajes huérfanos).
  - Reemplaza `estado_bicicletas` por `estado_actualizado` recibido.
  - Apendea `nueva_entrada` a `log_operaciones` (idempotente por `operacion_id`).
  - Persiste a disco (`log_coordinador_{id}.jsonl`).
  - Responde `LockLiberado { exito: true }` a la estación que liberó.
  - Si `cola_espera` no está vacía, extrae el siguiente y le envía `RespuestaLockLog { otorgado: true, estado_actual }`.
- **Timeout de lock huérfano**: el líder revisa periódicamente si `lock_holder.timestamp_otorgado` lleva más de `T_lock_max` segundos. En ese caso, asume que la estación cayó con el lock tomado y lo libera unilateralmente, pasando el turno al siguiente en la cola.

#### Comportamiento del `GestorRegistro` (solo activo cuando rol == Lider)

- Al recibir `RegistrarEstacion { estacion_id, coordenadas, addr_tcp }`:
  - Si `estacion_id` ya estaba en `estaciones_registradas`, actualiza la entrada (puede ser una estación que se reinició y cambió de addr).
  - Si es nueva, la agrega al mapa con `slots_libres = 0` y `slots_ocupados = 0` hasta que llegue su primera notificación.
  - Notifica el cambio a la fachada para replicarlo a la réplica (`SyncRegistro`, diseño a futuro).
- Al recibir `NotificarEstadoEstacion { estacion_id, slots_libres, slots_ocupados, timestamp }`:
  - Si el `timestamp` es más reciente que el almacenado, actualiza `cache_estado_estaciones[estacion_id]`.
  - Notifica el delta a la fachada para replicarlo a la réplica.
- Al recibir un pedido de `GestorConsultasApp` (`obtener_estaciones_en_radio { coordenadas, radio_km }`): devuelve la lista de `InfoEstacionRegistrada` + su estado cacheado cuya distancia a las coordenadas dadas es ≤ `radio_km`. La respuesta se construye directamente desde el caché sin contactar a las estaciones.
- Al recibir de la fachada un `SyncRegistro { estaciones_registradas, cache_estado_estaciones }`: reemplaza sus mapas por los recibidos (caso en que este nodo acaba de pasar a ser réplica o líder).

#### Comportamiento del `GestorConsultasApp` (solo activo cuando rol == Lider)

- Al recibir `ConsultarDisponibilidadCercana { usuario_id, coordenadas, radio_km }` desde una app:
  - Le pide al `GestorRegistro` la lista de estaciones en ese radio junto con su estado cacheado.
  - Arma y responde inmediatamente `RespuestaDisponibilidadCercana { estaciones }` con la información del caché. No envía ningún mensaje a las estaciones.

#### Comportamiento de liderazgo del `NodoCoordinador` (siempre activo en todos los nodos)

- Al recibir `QuienEsLider` (de cualquier proceso): responde `InfoLider { id_lider, addr_tcp_lider }` con el líder actual conocido (cualquier nodo del clúster sabe quién es).
- **Heartbeat al líder** (cuando rol ≠ Lider): cada `T_heartbeat` segundos envía un ping TCP al líder. Si pasan `T_heartbeat_max` segundos sin respuesta, considera al líder caído e inicia Bully.
- **Algoritmo Bully**:
  - Al detectar caída del líder, envía `Eleccion { id_nodo: id_propio }` a los nodos con ID mayor.
  - Al recibir `Eleccion { id_nodo }` de un nodo con ID menor, responde `OkBully` y comienza su propia elección hacia nodos con ID > id_propio.
  - Si no recibe ningún `OkBully` en `T_eleccion` segundos, se autoproclama líder: actualiza `rol = Lider`, envía `Coordinador { id_lider, addr_tcp }` a todos los demás nodos y a las estaciones conectadas, y dispara la recuperación de estado.
- **Recuperación de estado al convertirse en líder**: envía `PedirLogCompleto` a cada uno de los otros nodos. Recibe `LogCompleto { entradas }`, hace merge por `operacion_id` (idempotente) y reconstruye su `GestorLog` local con el resultado. El registro de estaciones se restaura aparte desde la réplica (ver `SyncRegistro`).
- **Sincronización con la réplica** (cuando rol == Lider): designa al nodo con segundo mayor ID disponible como réplica. Ante cada nueva entrada del `GestorLog` reenvía el delta a la réplica con `ReplicarEntrada`; ante cada cambio del `GestorRegistro` (nueva estación o disponibilidad) lo replica con `SyncRegistro` (diseño a futuro). Si la réplica cae, redesigna a otro nodo.
- Al recibir `Coordinador { id_lider, addr_tcp }`: actualiza `id_lider` y `addr_lider`. Si era líder y otro nodo lo destronó (caso de partición de red que se recompuso), pasa a `rol = Normal`.

#### Protocolos

- **TCP** para toda comunicación entre nodos coordinadores y con estaciones.

#### Casos de interés

**Caso feliz — Estación toma y libera el lock:**
1. Estación envía `PedirLockLog`.
2. Líder otorga: `RespuestaLockLog { otorgado: true, estado_actual: <snapshot> }`.
3. Estación hace su operación (pre-autoriza pago, modifica el snapshot, etc.).
4. Estación envía `LiberarLockLog` con `estado_actualizado` y `nueva_entrada`.
5. Líder aplica, persiste, responde `LockLiberado { exito: true }`.

**Caso borde — Dos estaciones piden el lock simultáneamente:**

Ambas estaciones mandan `PedirLockLog` en paralelo sin saber una de la otra. El coordinador, como actor que procesa mensajes de a uno, serializa el acceso:

1. Estación A llega primero: `lock_holder = A`, responde `otorgado: true`.
2. Estación B llega segundo: se encola en `cola_espera` y queda bloqueada esperando, sin recibir respuesta aún.
3. A termina y libera con su snapshot actualizado.
4. Líder atiende a B: le envía `RespuestaLockLog { otorgado: true, estado_actual: <snapshot ya modificado por A> }`.
5. B trabaja con el snapshot actualizado (ve los cambios de A).

**Caso de falla — Estación cae con el lock tomado:**
1. Líder detecta que el `lock_holder` lleva más de `T_lock_max` segundos.
2. Libera el lock unilateralmente, asume que la estación cayó.
3. Pasa el turno al siguiente en la cola.
4. Cuando la estación caída se recupere y reintente, el coordinador descartará entradas deprecadas por `operacion_id`.

**Caso de falla — Caída del líder:**
1. Un nodo `Normal` detecta timeout de heartbeat (o respuesta TCP fallida) hacia el líder.
2. Inicia algoritmo Bully: envía `Eleccion` a nodos con ID mayor.
3. El nodo con mayor ID activo se autoproclama líder y anuncia `Coordinador` a todos.
4. El nuevo líder envía `PedirLogCompleto` a cada uno de los otros nodos.
5. Recibe los logs, hace merge por `operacion_id` (descartando duplicados), reconstruye `estado_bicicletas` reproduciendo el log mergeado.
6. Designa arbitrariamente al nodo réplica quién almacena una copia del log del líder (iterativamente actualizado).
7. A partir de ese momento atiende `PedirLockLog`. Cualquier lock que estaba activo se pierde (la estación reintenta).

---

## Modelos de Concurrencia Distribuida

### 1. Algoritmo Bully — Elección del Líder del Clúster Coordinador

Se usa para elegir el nodo líder del clúster de `NodoCoordinador`. Ante la caída del líder, el nodo con mayor ID entre los activos gana la elección. Garantiza que siempre haya exactamente un líder disponible para arbitrar el lock del log.

**Mensajes:**

```rust
struct Eleccion { id_nodo: u32 }
struct OkBully { id: u32 }      // incluye el id del remitente
struct Coordinador {
    id_lider: u32,
    addr_tcp: String,
    id_replica: Option<u32>,       // réplica designada por el nuevo líder
    addr_replica: Option<String>,
}
struct PedirLogCompleto {}
struct LogCompleto { entradas: Vec<EntradaLog> }
```

**Flujo:**
1. Nodo A detecta caída del líder → envía `Eleccion` a nodos con ID > A.
2. Nodo B (ID > A) responde `OkBully` y a su vez inicia su propia elección hacia nodos con ID > B.
3. El nodo con mayor ID no recibe ningún `OkBully` → se proclama líder.
4. Anuncia `Coordinador` a todos los nodos y a las estaciones conectadas.
5. Envía `PedirLogCompleto` a los otros nodos y reconstruye su estado por merge de logs (idempotente por `operacion_id`).
6. El nuevo líder designa como **réplica** al nodo con segundo mayor ID disponible. La réplica recibe una copia del log y de `estaciones_registradas` ante cada cambio, de forma que si el líder cae nuevamente la réplica puede transferir el estado completo al próximo líder sin necesidad de merge.

### 2. Exclusión Mutua Distribuida Centralizada — Lock sobre el Log Global

Se usa para garantizar acceso serializado al log global y al `estado_bicicletas`. El líder del clúster coordinador actúa como **árbitro único**, manteniendo:
- `lock_holder`: la estación que actualmente posee el lock (o `None`).
- `cola_espera`: FIFO de pedidos pendientes.

Las estaciones son los **clientes** que piden el lock para realizar operaciones que modifican el estado global (alquiler, devolución, robo detectado).

**Mensajes:**

```rust
struct PedirLockLog    { estacion_id: u32, operacion_id: String }
struct RespuestaLockLog { operacion_id: String, otorgado: bool,
                          estado_actual: HashMap<u32, EstadoBici> }
struct LiberarLockLog  { estacion_id: u32, operacion_id: String,
                          estado_actualizado: HashMap<u32, EstadoBici>,
                          nueva_entrada: EntradaLog }
struct LockLiberado    { operacion_id: String, exito: bool }
```

**Flujo:**
1. La estación envía `PedirLockLog`.
2. Si el lock está libre, el líder responde `RespuestaLockLog { otorgado: true, estado_actual }` y registra a la estación como `lock_holder`.
3. Si está tomado, encola y no responde aún. Cuando se libera y le toca el turno, le envía `RespuestaLockLog`.
4. La estación trabaja sobre el snapshot recibido (valida, ejecuta su lógica, modifica el snapshot).
5. Envía `LiberarLockLog` con el snapshot actualizado y la nueva entrada del log.
6. El líder aplica los cambios, persiste, responde `LockLiberado` y pasa el turno al siguiente en cola.

**Por qué centralizada y no descentralizada:** el clúster de coordinadores ya tiene un líder elegido por Bully, así que aprovechamos esa figura existente. Además es más simple de implementar y razonar para el alcance del trabajo.

**Caso de falla — Estación cae con el lock tomado:**
- Cada `LockHolder` tiene un `timestamp_otorgado`. El líder libera automáticamente los locks con más de `T_lock_max` segundos de antigüedad (timeout) y avanza la cola.

**Caso de falla — Líder cae:**
- Bully elige uno nuevo. El nuevo líder arranca con `lock_holder = None` y `cola_espera` vacía. Las estaciones que estaban esperando o sosteniendo un lock reintentan al detectar el nuevo líder. La idempotencia por `operacion_id` evita duplicados.

**Modo offline:** si la estación no tiene conexión con el coordinador, no puede pedir el lock. Permite la operación localmente, la persiste como pendiente en `log_estacion_{id}.jsonl` y reintenta al reconectarse (tomando el lock una vez por cada entrada acumulada).

---

## Detección de Robo

Cada estación que despachó una bicicleta mantiene el préstamo en `bicicletas_prestadas`. Un timer interno verifica periódicamente si alguna bicicleta lleva más de 8 horas sin ser devuelta. En ese caso, la estación toma el lock del log y registra una `EntradaLog` con `TipoEvento::RoboDetectado`, y el `estado_bicicletas[bici_id].estado` pasa a `PosibleRobo`.

La estación destino conoce la estación origen porque el usuario la informa al momento de la devolución (el préstamo activo en `AppUsuario` guarda `addr_tcp_origen`).

---

## Diagramas de Arquitectura

### Diagrama de Despliegue

Vista de despliegue del sistema: cada proceso independiente, los actores internos y los protocolos de transporte usados en cada conexión.

![Diagrama de Despliegue](./docs/diagrama_despliegue.png)

### Diagrama de Entidades

El diagrama de entidades ilustra las entidades principales del sistema, su estado interno y cómo se componen.

![Diagrama de Entidades](./docs/diagrama_entidades.png)

---

## Persistencia y Logs

Los datos persistentes se almacenan en archivos JSON Lines (`.jsonl`):

- `log_estacion_{id}.jsonl`: operaciones pendientes de loguear al coordinador (Store and Forward).
- `log_coordinador_{id}.jsonl`: log global de eventos del sistema persistido por cada nodo del clúster. Contiene los timestamps de inicio y devolución de cada préstamo, desde los cuales el coordinador calcula el monto: `monto = tarifa_por_minuto × (timestamp_devolucion − timestamp_alquiler)`.

---

# Cambios para la segunda entrega

Esta sección resume los cambios de diseño respecto al README de la **primera entrega**. El cuerpo del documento ya refleja el diseño vigente; acá se listan, agrupados por tema, las diferencias frente a la versión original.

## 1. Descubrimiento y disponibilidad de estaciones: de UDP a event-driven vía el coordinador

- Se **eliminó el actor interno `AdministradorVecinos`** y todo el esquema de **UDP broadcast** entre estaciones (`AnuncioEstacion`, heartbeats UDP periódicos, `VecinoCaido`).
- Las estaciones ya no se descubren ni cachean entre sí. Ahora, ante cada evento relevante (alquiler, devolución, cambio de disponibilidad), la estación envía `NotificarEstadoEstacion` por TCP al coordinador.
- El coordinador (`GestorRegistro`) mantiene un caché `cache_estado_estaciones` y responde las consultas de la app directamente desde ese caché.
- En consecuencia: `Estacion` perdió `addr_admin_vecinos` y `vecinos_cercanos`; `InfoEstacion` perdió los campos de caché UDP (`slots_libres`, `slots_ocupados`, `ultimo_anuncio`); el protocolo quedó **solo TCP** (se eliminó la comunicación estación↔estación y el UDP).

## 2. Consulta de disponibilidad de la app: respuesta desde caché

- Antes, ante `ConsultarDisponibilidadCercana`, el líder preguntaba **en tiempo real** a cada estación del radio (`ConsultarEstado` / `RespuestaConsultaEstado`) y agregaba las respuestas con timeouts (`ConsultaPendiente`).
- Ahora el líder responde **inmediatamente desde el caché** del `GestorRegistro`, sin contactar a las estaciones. Se eliminaron `RespuestaConsultaEstado`, `ConsultaPendiente` y toda la lógica de agregación con deadlines del `GestorConsultasApp`.

## 3. Cálculo del monto y flujo de devolución

- Antes la **estación destino** calculaba el monto proporcional al tiempo y se lo informaba a la **estación origen** vía `ConfirmarDevolucion`, que realizaba el cobro.
- Ahora la estación toma el lock, registra la devolución con su `timestamp`, y **el coordinador calcula el monto desde el log**. Se eliminó el flujo `ConfirmarDevolucion` (estación↔estación).
- Persistencia: se quitó `estado_prestamos_{id}.jsonl`; el `log_coordinador_{id}.jsonl` ahora guarda los timestamps necesarios para el cálculo del monto.

## 4. Liderazgo: del sub-actor `GestorLider` a la fachada `NodoCoordinador`

- Se **eliminó el sub-actor `GestorLider`** del diseño. Toda la lógica de liderazgo (algoritmo Bully, heartbeats, designación y sincronización con la réplica, `QuienEsLider`) vive ahora en la **fachada `NodoCoordinador`**.
- La fachada incorporó el estado de liderazgo: `rol`, `id_lider`, `addr_lider`, `id_replica`, `addr_replica`, `en_eleccion` y `nodos_vecinos` (conexiones TCP activas).

## 5. Mensajería del clúster

- `Ok {}` → **`OkBully { id }`** (el id del remitente viaja en el mensaje para identificar la respuesta).
- `Coordinador` ahora propaga la réplica designada: `+ id_replica, addr_replica`.
- **Mensajes nuevos**: `Identificacion` (presentación entre nodos al establecer la conexión), `Ping`/`Pong` (heartbeat TCP entre nodos) y `ReplicarEntrada` (del líder a la réplica, replica cada entrada nueva del log).
- El `SyncLog` conceptual se reemplazó por `ReplicarEntrada`.

## 6. Tipos y mensajes varios

- `transaccion_id` pasó de `u32` a **`String`** en `PreautorizarPago`, `CobrarPago`, `CancelarPago` y `CobroPendiente` (coherente con el formato `"{usuario_id}-{bici_id}-{timestamp}"`).
- `RespuestaOperacion` sumó `addr_tcp_estacion: Option<String>` (para que la app se conecte directo a la estación elegida).
- `GestorLog` sumó `persistencia`; `GestorRegistro` sumó `cache_estado_estaciones`.

## 7. Otros

- Se agregó la sección **"Cómo ejecutar"** con los scripts (en `rousters/scripts/`).

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Geo
// ---------------------------------------------------------------------------

/// Coordenadas geográficas de una estación o un usuario.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Coordenadas {
    pub latitud: f64,
    pub longitud: f64,
}

// ---------------------------------------------------------------------------
// Slot
// ---------------------------------------------------------------------------

/// Estado de un slot físico de la estación.
///
/// - `Libre`: el slot está vacío y disponible para recibir una devolución.
/// - `Ocupado(bici_id)`: el slot contiene la bicicleta con el identificador dado.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoSlot {
    Libre,
    Ocupado(u32),
}

// ---------------------------------------------------------------------------
// Bicicleta
// ---------------------------------------------------------------------------

/// Estado global de una bicicleta en el sistema.
///
/// - `Disponible`: la bici está en una estación, lista para alquilar.
/// - `Alquilada`: la bici está en posesión de un usuario.
/// - `PosibleRobo`: la bici no fue devuelta después de 8 horas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoBicicleta {
    Disponible,
    Alquilada,
    PosibleRobo,
}

/// Snapshot del estado de una bicicleta en un momento dado.
///
/// Se usa dentro del `GestorLog` para mantener el estado derivado del log,
/// y se envía a las estaciones cuando se les otorga el lock.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoBici {
    pub bici_id: u32,
    pub estado: EstadoBicicleta,
    pub ultima_estacion_conocida: u32,
    pub usuario_actual: Option<u32>,
    pub timestamp_ultimo_evento: u64,
}

// ---------------------------------------------------------------------------
// Log
// ---------------------------------------------------------------------------

/// Tipo de evento registrado en el log global de operaciones.
///
/// - `Alquiler`: una bicicleta fue alquilada.
/// - `Devolucion`: una bicicleta fue devuelta.
/// - `RoboDetectado`: se detectó una posible sustracción (8h sin devolución).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TipoEvento {
    Alquiler,
    Devolucion,
    RoboDetectado,
}

/// Entrada individual del log global de operaciones.
///
/// Cada entrada es inmutable una vez persistida; el estado del sistema
/// se reconstruye reproduciendo la secuencia de entradas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntradaLog {
    pub operacion_id: String,
    pub tipo: TipoEvento,
    pub bici_id: u32,
    pub usuario_id: u32,
    pub estacion_id: u32,
    pub timestamp: u64,
    pub monto: Option<f64>,
}

// ---------------------------------------------------------------------------
// Préstamo
// ---------------------------------------------------------------------------

/// Información de un préstamo activo registrado por la estación de origen.
///
/// Se almacena en `bicicletas_prestadas` de la estación y se usa para
/// detectar robos (tiempo límite de 8h) y para asociar devoluciones.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoPrestamo {
    pub usuario_id: u32,
    pub timestamp_inicio: u64,
    pub estacion_origen_id: u32,
    pub monto_preautorizado: f64,
    pub transaccion_id: String,
}

// ---------------------------------------------------------------------------
// Estación
// ---------------------------------------------------------------------------

/// Información resumida de una estación para enviar entre procesos.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacion {
    pub id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Información de una estación y su disponibilidad actual, usada en
/// las respuestas a consultas de `AppUsuario`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionDisponibilidad {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
}

/// Datos de registro de una estación en el coordinador.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionRegistrada {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Caché del estado de slots de una estación, mantenido por el `GestorRegistro`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoSlotsEstacion {
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

// ---------------------------------------------------------------------------
// Nodo del clúster coordinador
// ---------------------------------------------------------------------------

/// Información de un nodo del clúster coordinador.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoNodo {
    pub id: u32,
    pub addr_tcp: String,
}

/// Rol actual de un nodo dentro del clúster coordinador.
///
/// - `Lider`: nodo que arbitra el lock distribuido y atiende consultas.
/// - `Replica`: nodo que mantiene una copia del log para recuperación.
/// - `Normal`: nodo del clúster sin responsabilidades especiales.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RolNodo {
    Lider,
    Replica,
    Normal,
}

/// Representa el lock del log global otorgado a una estación.
///
/// El `timestamp_otorgado` se usa para detectar locks huérfanos por timeout.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockHolder {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub timestamp_otorgado: u64,
}

/// Estación en espera del lock del log, encolada en orden FIFO.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnEspera {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub addr_tcp_estacion: String,
}

// ---------------------------------------------------------------------------
// Transacciones (ProcesadorPagos)
// ---------------------------------------------------------------------------

/// Estado de una transacción de pago.
///
/// - `Preautorizada`: fondos retenidos (alquiler iniciado).
/// - `Cobrada`: monto final cobrado (devolución completada).
/// - `Cancelada`: pre-autorización cancelada (alquiler abortado).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoTransaccion {
    Preautorizada,
    Cobrada,
    Cancelada,
}

/// Transacción registrada por el `ProcesadorPagos`.
///
/// Almacena toda la información de principio a fin de un pago,
/// desde la preautorización hasta el cobro o cancelación.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaccion {
    pub transaccion_id: String,
    pub usuario_id: u32,
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub monto_preautorizado: f64,
    pub estado: EstadoTransaccion,
    pub timestamp_preautorizacion: u64,
    pub monto_cobrado: Option<f64>,
    pub timestamp_cobro: Option<u64>,
}

// ---------------------------------------------------------------------------
// AppUsuario
// ---------------------------------------------------------------------------

/// Préstamo activo que tiene un usuario en un momento dado.
///
/// Se almacena en el estado interno de `AppUsuario` para saber qué bici
/// tiene alquilada y a qué estación debe devolverla.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrestamoActivo {
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub addr_tcp_origen: String,
    pub timestamp_inicio: u64,
    pub transaccion_id: String,
}

// ---------------------------------------------------------------------------
// Store & Forward
// ---------------------------------------------------------------------------

/// Operación pendiente de ser registrada en el log global (modo offline).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperacionPendiente {
    pub operacion_id: u32,
    pub nueva_entrada: EntradaLog,
    pub reintentos: u32,
}

/// Cobro pendiente de ser enviado al procesador de pagos.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CobroPendiente {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub reintentos: u32,
}

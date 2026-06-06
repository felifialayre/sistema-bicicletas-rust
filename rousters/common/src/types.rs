use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Geo
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Coordenadas {
    pub latitud: f64,
    pub longitud: f64,
}

// ---------------------------------------------------------------------------
// Slot
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoSlot {
    Libre,
    Ocupado(u32),
}

// ---------------------------------------------------------------------------
// Bicicleta
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoBicicleta {
    Disponible,
    Alquilada,
    PosibleRobo,
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TipoEvento {
    Alquiler,
    Devolucion,
    RoboDetectado,
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacion {
    pub id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionDisponibilidad {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionRegistrada {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoSlotsEstacion {
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

// ---------------------------------------------------------------------------
// Nodo del clúster coordinador
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoNodo {
    pub id: u32,
    pub addr_tcp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RolNodo {
    Lider,
    Replica,
    Normal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockHolder {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub timestamp_otorgado: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnEspera {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub addr_tcp_estacion: String,
}

// ---------------------------------------------------------------------------
// Transacciones (ProcesadorPagos)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoTransaccion {
    Preautorizada,
    Cobrada,
    Cancelada,
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperacionPendiente {
    pub operacion_id: u32,
    pub nueva_entrada: EntradaLog,
    pub reintentos: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CobroPendiente {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub reintentos: u32,
}

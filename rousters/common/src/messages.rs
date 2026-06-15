use actix::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::types::*;

// ---------------------------------------------------------------------------
// Actor types for discovery
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ActorType {
    NodoCoordinador,
    Estacion,
    AppUsuario,
    ProcesadorPagos,
}

// ---------------------------------------------------------------------------
// Estacion ↔ ProcesadorPagos
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct PreautorizarPago {
    pub transaccion_id: u32,
    pub usuario_id: u32,
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub monto: f64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct CobrarPago {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub estacion_destino_id: u32,
    pub timestamp_devolucion: u64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct CancelarPago {
    pub transaccion_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaPago {
    pub transaccion_id: String,
    pub exito: bool,
    pub mensaje: String,
}

// ---------------------------------------------------------------------------
// Estacion ↔ NodoCoordinador
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RegistrarEstacion {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotificarEstadoEstacion {
    pub estacion_id: u32,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaLockLog")]
pub struct PedirLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaLockLog {
    pub operacion_id: String,
    pub otorgado: bool,
    pub estado_actual: HashMap<u32, EstadoBici>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "LockLiberado")]
pub struct LiberarLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LockLiberado {
    pub operacion_id: String,
    pub exito: bool,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ReplicarEntrada {
    pub entrada: EntradaLog,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ResultadoOperacionLog {
    pub operacion_id: u32,
    pub exito: bool,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NuevaEstacionVecina {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct VecinasExistentes {
    pub vecinas: Vec<InfoEstacion>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ConsultarEstado {
    pub consulta_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ConfirmarDevolucion {
    pub bici_id: u32,
    pub estacion_destino_id: u32,
    pub timestamp_devolucion: u64,
    pub monto_final: f64,
}

// ---------------------------------------------------------------------------
// AppUsuario ↔ NodoCoordinador
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaDisponibilidadCercana")]
pub struct ConsultarDisponibilidadCercana {
    pub usuario_id: u32,
    pub coordenadas: Coordenadas,
    pub radio_km: f64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaDisponibilidadCercana {
    pub estaciones: Vec<InfoEstacionDisponibilidad>,
}

// ---------------------------------------------------------------------------
// AppUsuario ↔ Estacion
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarAlquiler {
    pub usuario_id: u32,
    pub slot_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarDevolucion {
    pub usuario_id: u32,
    pub bici_id: u32,
    pub slot_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaOperacion {
    pub exito: bool,
    pub mensaje: String,
    pub bici_id: Option<u32>,
    pub transaccion_id: Option<String>,
    pub monto: Option<f64>,
    pub addr_tcp_estacion: Option<String>,
}

// ---------------------------------------------------------------------------
// Bully (NodoCoordinador ↔ NodoCoordinador)
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Eleccion {
    pub id_nodo: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct OkBully;

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Coordinador {
    pub id_lider: u32,
    pub addr_tcp: String,
    /// Nodo réplica designado por el líder (mayor ID vecino vivo). `None` si no hay vecinos.
    pub id_replica: Option<u32>,
    pub addr_replica: Option<String>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "InfoLider")]
pub struct QuienEsLider;

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct InfoLider {
    pub id_lider: u32,
    pub addr_tcp_lider: String,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "LogCompleto")]
pub struct PedirLogCompleto;

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LogCompleto {
    pub entradas: Vec<EntradaLog>,
}

// ---------------------------------------------------------------------------
// Administración / Auditoría
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaEstadoBicis")]
pub struct ConsultarEstadoBicis {
    pub filtro: Option<EstadoBicicleta>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaEstadoBicis {
    pub bicicletas: Vec<EstadoBici>,
}

// ---------------------------------------------------------------------------
// SlotActor (interno de Estacion)
// ---------------------------------------------------------------------------

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct BicicletaDetectada {
    pub bici_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LiberarSlot {
    pub bici_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct AsegurarSlot {
    pub bici_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub slot_id: u32,
    pub bici_id: u32,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct SlotLiberado {
    pub slot_id: u32,
}

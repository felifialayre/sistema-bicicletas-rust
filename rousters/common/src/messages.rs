//! Mensajes que intercambian los actores del sistema.
//!
//! Cada struct representa un mensaje Actix con su tipo de respuesta asociado.
//! Se serializan con serde para transmisión TCP entre procesos.

use actix::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::types::{
    Coordenadas, EntradaLog, EstadoBici, EstadoBicicleta, InfoEstacion, InfoEstacionDisponibilidad,
};

/// Tipo de actor en el sistema.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ActorType {
    NodoCoordinador,
    Estacion,
    AppUsuario,
    ProcesadorPagos,
}

/// Solicitud para asegurar un slot.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct AsegurarSlot {
    pub bici_id: u32,
}

/// Notificación de bicicleta detectada.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct BicicletaDetectada {
    pub bici_id: u32,
}

/// Solicitud de cancelación de pago.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct CancelarPago {
    pub transaccion_id: u32,
}

/// Solicitud de cobro de pago.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct CobrarPago {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub estacion_destino_id: u32,
    pub timestamp_devolucion: u64,
}

/// Confirmación de devolución de bicicleta.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ConfirmarDevolucion {
    pub bici_id: u32,
    pub estacion_destino_id: u32,
    pub timestamp_devolucion: u64,
    pub monto_final: f64,
}

/// Consulta de disponibilidad cercana.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaDisponibilidadCercana")]
pub struct ConsultarDisponibilidadCercana {
    pub usuario_id: u32,
    pub coordenadas: Coordenadas,
    pub radio_km: f64,
}

/// Consulta de estado de estación.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ConsultarEstado {
    pub consulta_id: u32,
}

/// Consulta de estado de bicicletas.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaEstadoBicis")]
pub struct ConsultarEstadoBicis {
    pub filtro: Option<EstadoBicicleta>,
}

/// Mensaje de coordinador para identificación.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Coordinador {
    pub id_lider: u32,
    pub addr_tcp: String,
    pub id_replica: Option<u32>,
    pub addr_replica: Option<String>,
}

/// Mensaje de elección Bully.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Eleccion {
    pub id_nodo: u32,
}

/// Información sobre el líder actual.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct InfoLider {
    pub id_lider: u32,
    pub addr_tcp_lider: String,
}

/// Solicitud de liberación del lock del log.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "LockLiberado")]
pub struct LiberarLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

/// Solicitud de liberación de slot.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LiberarSlot {
    pub bici_id: u32,
}

/// Confirmación de lock liberado.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LockLiberado {
    pub operacion_id: String,
    pub exito: bool,
}

/// Log completo de un nodo.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct LogCompleto {
    pub entradas: Vec<EntradaLog>,
}

/// Notificación de estado de estación.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotificarEstadoEstacion {
    pub estacion_id: u32,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

/// Presentación a una nueva estación vecina.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NuevaEstacionVecina {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Respuesta Ok en elección Bully.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct OkBully;

/// Solicitud de lock del log.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaLockLog")]
pub struct PedirLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
}

/// Solicitud de log completo.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "LogCompleto")]
pub struct PedirLogCompleto;

/// Preautorización de pago.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaPago")]
pub struct PreautorizarPago {
    pub transaccion_id: u32,
    pub usuario_id: u32,
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub monto: f64,
}

/// Consulta de quién es el líder.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "InfoLider")]
pub struct QuienEsLider;

/// Registro de una estación en el coordinador.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RegistrarEstacion {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Replicación de entrada en el log.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ReplicarEntrada {
    pub entrada: EntradaLog,
}

/// Respuesta a consulta de disponibilidad.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaDisponibilidadCercana {
    pub estaciones: Vec<InfoEstacionDisponibilidad>,
}

/// Respuesta a consulta de estado de bicis.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaEstadoBicis {
    pub bicicletas: Vec<EstadoBici>,
}

/// Respuesta a solicitud de lock del log.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaLockLog {
    pub operacion_id: String,
    pub otorgado: bool,
    pub estado_actual: HashMap<u32, EstadoBici>,
}

/// Respuesta a operación de alquiler/devolución.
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

/// Respuesta a solicitud de pago.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RespuestaPago {
    pub transaccion_id: String,
    pub exito: bool,
    pub mensaje: String,
}

/// Resultado de una operación en el log global.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ResultadoOperacionLog {
    pub operacion_id: u32,
    pub exito: bool,
}

/// Notificación de slot liberado.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct SlotLiberado {
    pub slot_id: u32,
}

/// Notificación de slot listo.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub slot_id: u32,
    pub bici_id: u32,
}

/// Solicitud de alquiler de bicicleta.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarAlquiler {
    pub usuario_id: u32,
    pub slot_id: u32,
}

/// Solicitud de devolución de bicicleta.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarDevolucion {
    pub usuario_id: u32,
    pub bici_id: u32,
    pub slot_id: u32,
}

/// Lista de vecinas existentes al conectarse.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct VecinasExistentes {
    pub vecinas: Vec<InfoEstacion>,
}

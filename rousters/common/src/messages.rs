use actix::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::types::*;

// ---------------------------------------------------------------------------
// Actor types for discovery
// ---------------------------------------------------------------------------

/// Identifica el tipo de un actor remoto en la red.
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

/// Solicitud de pre-autorización de pago al ProcesadorPagos.
///
/// Se envía al iniciar un alquiler para retener fondos en la tarjeta del usuario.
#[derive(Message)]
#[rtype(result = "RespuestaPago")]
pub struct PreautorizarPago {
    pub transaccion_id: u32,
    pub usuario_id: u32,
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub monto: f64,
}

/// Solicitud de cobro del monto final al ProcesadorPagos.
///
/// Se envía al completar una devolución.
#[derive(Message)]
#[rtype(result = "RespuestaPago")]
pub struct CobrarPago {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub estacion_destino_id: u32,
    pub timestamp_devolucion: u64,
}

/// Solicitud de cancelación de una pre-autorización existente.
#[derive(Message)]
#[rtype(result = "RespuestaPago")]
pub struct CancelarPago {
    pub transaccion_id: u32,
}

/// Respuesta del ProcesadorPagos ante una operación de pago.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaPago {
    pub transaccion_id: String,
    pub exito: bool,
    pub mensaje: String,
}

// ---------------------------------------------------------------------------
// Estacion ↔ NodoCoordinador
// ---------------------------------------------------------------------------

/// Registro de una estación en el clúster coordinador al iniciar.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarEstacion {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Notificación event-driven del cambio de estado de slots de una estación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct NotificarEstadoEstacion {
    pub estacion_id: u32,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

/// Solicitud de lock del log global.
///
/// La estación pide el lock para leer-modificar-escribir el estado global.
/// Si el lock está libre, el líder otorga el lock y envía el snapshot actual.
#[derive(Message)]
#[rtype(result = "RespuestaLockLog")]
pub struct PedirLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
}

/// Respuesta del líder al pedido de lock.
///
/// Si `otorgado` es `true`, `estado_actual` contiene el snapshot del estado global.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaLockLog {
    pub operacion_id: String,
    pub otorgado: bool,
    pub estado_actual: HashMap<u32, EstadoBici>,
}

/// Liberación del lock con el snapshot actualizado y la nueva entrada del log.
#[derive(Message)]
#[rtype(result = "LockLiberado")]
pub struct LiberarLockLog {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

/// Confirmación de que el lock fue liberado exitosamente.
#[derive(Message)]
#[rtype(result = "()")]
pub struct LockLiberado {
    pub operacion_id: String,
    pub exito: bool,
}

/// Resultado de una operación sobre el log, informado desde `AdministradorRed`.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ResultadoOperacionLog {
    pub operacion_id: u32,
    pub exito: bool,
}

/// Notificación del líder a una estación sobre una nueva estación vecina.
#[derive(Message)]
#[rtype(result = "()")]
pub struct NuevaEstacionVecina {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Lista de vecinas existentes enviada a una estación recién registrada.
#[derive(Message)]
#[rtype(result = "()")]
pub struct VecinasExistentes {
    pub vecinas: Vec<InfoEstacion>,
}

/// Solicitud del líder a una estación para que reporte su estado actual.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarEstado {
    pub consulta_id: u32,
}

/// Confirmación de devolución enviada desde la estación destino a la origen.
#[derive(Message)]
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

/// Consulta del usuario al líder sobre estaciones cercanas con disponibilidad.
#[derive(Message)]
#[rtype(result = "RespuestaDisponibilidadCercana")]
pub struct ConsultarDisponibilidadCercana {
    pub usuario_id: u32,
    pub coordenadas: Coordenadas,
    pub radio_km: f64,
}

/// Respuesta del líder con la lista de estaciones cercanas y su disponibilidad.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaDisponibilidadCercana {
    pub estaciones: Vec<InfoEstacionDisponibilidad>,
}

// ---------------------------------------------------------------------------
// AppUsuario ↔ Estacion
// ---------------------------------------------------------------------------

/// Solicitud de alquiler de una bicicleta en un slot específico.
#[derive(Message)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarAlquiler {
    pub usuario_id: u32,
    pub slot_id: u32,
}

/// Solicitud de devolución de una bicicleta en un slot específico.
#[derive(Message)]
#[rtype(result = "RespuestaOperacion")]
pub struct SolicitarDevolucion {
    pub usuario_id: u32,
    pub bici_id: u32,
    pub slot_id: u32,
}

/// Respuesta a una operación de alquiler o devolución.
///
/// En alquileres exitosos, `bici_id` y `transaccion_id` están presentes.
/// En devoluciones exitosas, `monto` contiene el monto cobrado.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaOperacion {
    pub exito: bool,
    pub mensaje: String,
    pub bici_id: Option<u32>,
    pub transaccion_id: Option<String>,
    pub monto: Option<f64>,
}

// ---------------------------------------------------------------------------
// Bully (NodoCoordinador ↔ NodoCoordinador)
// ---------------------------------------------------------------------------

/// Mensaje de inicio de elección Bully: el emisor notifica su ID a nodos mayores.
#[derive(Message)]
#[rtype(result = "()")]
pub struct Eleccion {
    pub id_nodo: u32,
}

/// Respuesta a un mensaje de elección: indica que hay un nodo con mayor ID vivo.
#[derive(Message)]
#[rtype(result = "()")]
pub struct OkBully;

/// Anuncio de nuevo líder a todos los nodos del clúster.
#[derive(Message)]
#[rtype(result = "()")]
pub struct Coordinador {
    pub id_lider: u32,
    pub addr_tcp: String,
}

/// Consulta de cualquier proceso externo para saber quién es el líder actual.
#[derive(Message)]
#[rtype(result = "InfoLider")]
pub struct QuienEsLider;

/// Respuesta con la identidad y dirección del líder actual.
#[derive(Message)]
#[rtype(result = "()")]
pub struct InfoLider {
    pub id_lider: u32,
    pub addr_tcp_lider: String,
}

/// Solicitud de un nuevo líder a los demás nodos para recuperar el log completo.
#[derive(Message)]
#[rtype(result = "LogCompleto")]
pub struct PedirLogCompleto;

/// Respuesta con el log completo de un nodo, usado para merge tras elección.
#[derive(Message)]
#[rtype(result = "()")]
pub struct LogCompleto {
    pub entradas: Vec<EntradaLog>,
}

// ---------------------------------------------------------------------------
// Administración / Auditoría
// ---------------------------------------------------------------------------

/// Consulta administrativa del estado global de todas las bicicletas.
#[derive(Message)]
#[rtype(result = "RespuestaEstadoBicis")]
pub struct ConsultarEstadoBicis {
    pub filtro: Option<EstadoBicicleta>,
}

/// Respuesta con el estado de todas las bicicletas (o las filtradas).
#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaEstadoBicis {
    pub bicicletas: Vec<EstadoBici>,
}

// ---------------------------------------------------------------------------
// SlotActor (interno de Estacion)
// ---------------------------------------------------------------------------

/// Notificación de que una bicicleta se acerca al slot (simulado por consola).
#[derive(Message)]
#[rtype(result = "()")]
pub struct BicicletaDetectada {
    pub bici_id: u32,
}

/// Orden de liberar el slot (alquiler completado).
#[derive(Message)]
#[rtype(result = "()")]
pub struct LiberarSlot {
    pub bici_id: u32,
}

/// Orden de asegurar la bicicleta en el slot (devolución).
#[derive(Message)]
#[rtype(result = "()")]
pub struct AsegurarSlot {
    pub bici_id: u32,
}

/// Notificación del SlotActor a la estación: slot ocupado y listo.
#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub slot_id: u32,
    pub bici_id: u32,
}

/// Notificación del SlotActor a la estación: slot liberado exitosamente.
#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotLiberado {
    pub slot_id: u32,
}

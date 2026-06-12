use actix::{Actor, Context, Handler, MessageResult};
use common::{
    timestamp_secs, CancelarPago, CobrarPago, EstadoTransaccion, PreautorizarPago, RespuestaPago,
    Transaccion,
};
use log::error;
use std::collections::HashMap;

use crate::error::ProcesadorPagosError;

/// Actor que simula un procesador de pagos / banco externo.
///
/// Es un **mock** que siempre aprueba las operaciones. Mantiene un registro
/// de todas las transacciones para trazabilidad. Soporta tres operaciones:
/// - `PreautorizarPago`: retener fondos al iniciar un alquiler.
/// - `CobrarPago`: cobrar el monto final al completar una devolución.
/// - `CancelarPago`: cancelar una pre-autorización.
#[allow(dead_code)]
pub struct ProcesadorPagos {
    /// Dirección TCP de escucha.
    pub(crate) addr_tcp: String,
    /// Mapa de transacciones conocidas.
    pub(crate) transacciones: HashMap<String, Transaccion>,
}

impl ProcesadorPagos {
    /// Crea un nuevo `ProcesadorPagos`.
    ///
    /// # Arguments
    /// - `addr_tcp`: dirección TCP donde escuchar conexiones entrantes.
    pub fn new(addr_tcp: String) -> Self {
        Self {
            addr_tcp,
            transacciones: HashMap::new(),
        }
    }
}

impl Actor for ProcesadorPagos {
    type Context = Context<Self>;
}

/// Procesa una solicitud de pre-autorización de pago.
///
/// Crea una transacción en estado `Preautorizada`. Es idempotente:
/// si el `transaccion_id` ya existe, responde éxito sin duplicar.
impl Handler<PreautorizarPago> for ProcesadorPagos {
    type Result = MessageResult<PreautorizarPago>;

    fn handle(&mut self, msg: PreautorizarPago, _ctx: &mut Self::Context) -> MessageResult<PreautorizarPago> {
        if self.transacciones.contains_key(&msg.transaccion_id.to_string()) {
            return MessageResult(RespuestaPago {
                transaccion_id: msg.transaccion_id.to_string(),
                exito: true,
                mensaje: "Transacción ya preautorizada".to_string(),
            });
        }
        let ahora = timestamp_secs();
        if ahora == 0 {
            error!("{}", ProcesadorPagosError::SystemTime(
                "No se pudo obtener timestamp para preautorización".into()
            ));
        }
        self.transacciones.insert(
            msg.transaccion_id.to_string(),
            Transaccion {
                transaccion_id: msg.transaccion_id.to_string(),
                usuario_id: msg.usuario_id,
                bici_id: msg.bici_id,
                estacion_origen_id: msg.estacion_origen_id,
                monto_preautorizado: msg.monto,
                estado: EstadoTransaccion::Preautorizada,
                timestamp_preautorizacion: ahora,
                monto_cobrado: None,
                timestamp_cobro: None,
            },
        );
        MessageResult(RespuestaPago {
            transaccion_id: msg.transaccion_id.to_string(),
            exito: true,
            mensaje: "Preautorización exitosa".to_string(),
        })
    }
}

/// Procesa una solicitud de cobro de pago.
///
/// Transiciona la transacción de `Preautorizada` a `Cobrada`.
/// Rechaza transacciones `Cancelada`. Es idempotente para `Cobrada`.
impl Handler<CobrarPago> for ProcesadorPagos {
    type Result = MessageResult<CobrarPago>;

    fn handle(&mut self, msg: CobrarPago, _ctx: &mut Self::Context) -> MessageResult<CobrarPago> {
        let tid = msg.transaccion_id.to_string();
        let respuesta = match self.transacciones.get_mut(&tid) {
            Some(tx) => match tx.estado {
                EstadoTransaccion::Cobrada => RespuestaPago {
                    transaccion_id: tid,
                    exito: true,
                    mensaje: "Transacción ya cobrada".to_string(),
                },
                EstadoTransaccion::Cancelada => RespuestaPago {
                    transaccion_id: tid,
                    exito: false,
                    mensaje: "Transacción cancelada".to_string(),
                },
                EstadoTransaccion::Preautorizada => {
                    let ahora = timestamp_secs();
                    if ahora == 0 {
                        error!("{}", ProcesadorPagosError::SystemTime(
                            "No se pudo obtener timestamp para cobro".into()
                        ));
                    }
                    tx.estado = EstadoTransaccion::Cobrada;
                    tx.monto_cobrado = Some(msg.monto_final);
                    tx.timestamp_cobro = Some(ahora);
                    RespuestaPago {
                        transaccion_id: tid,
                        exito: true,
                        mensaje: "Cobro exitoso".to_string(),
                    }
                }
            },
            None => RespuestaPago {
                transaccion_id: tid,
                exito: false,
                mensaje: "Transacción no encontrada".to_string(),
            },
        };
        MessageResult(respuesta)
    }
}

/// Procesa una solicitud de cancelación de pago.
///
/// Transiciona la transacción a `Cancelada`, simulando la liberación
/// de los fondos retenidos.
impl Handler<CancelarPago> for ProcesadorPagos {
    type Result = MessageResult<CancelarPago>;

    fn handle(&mut self, msg: CancelarPago, _ctx: &mut Self::Context) -> MessageResult<CancelarPago> {
        let tid = msg.transaccion_id.to_string();
        let respuesta = match self.transacciones.get_mut(&tid) {
            Some(tx) => {
                tx.estado = EstadoTransaccion::Cancelada;
                RespuestaPago {
                    transaccion_id: tid,
                    exito: true,
                    mensaje: "Cancelación exitosa".to_string(),
                }
            }
            None => RespuestaPago {
                transaccion_id: tid,
                exito: false,
                mensaje: "Transacción no encontrada".to_string(),
            },
        };
        MessageResult(respuesta)
    }
}

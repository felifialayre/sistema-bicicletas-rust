use actix::{Actor, AsyncContext, Context, Handler, MessageResult};
use common::{
    messages::{CancelarPago, CobrarPago, PreautorizarPago, RespuestaPago},
    timestamp_secs,
    types::{EstadoTransaccion, Transaccion},
};
use log::{error, info};
use network::{Acceptor, EnviarMensaje, ErrorConexion, MensajeRecibido};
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

    /// Procesa una preautorización: registra la transacción como `Preautorizada`.
    fn handle_preautorizar(&mut self, msg: &PreautorizarPago) -> RespuestaPago {
        if self
            .transacciones
            .contains_key(&msg.transaccion_id.to_string())
        {
            info!("Banco: transacción {} ya preautorizada", msg.transaccion_id);
            return RespuestaPago {
                transaccion_id: msg.transaccion_id.to_string(),
                exito: true,
                mensaje: "Transacción ya preautorizada".to_string(),
            };
        }
        let ahora = timestamp_secs();
        if ahora == 0 {
            error!(
                "{}",
                ProcesadorPagosError::SystemTime(
                    "No se pudo obtener timestamp para preautorización".into()
                )
            );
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
        info!(
            "Banco: transacción {} preautorizada (bici {}, usuario {})",
            msg.transaccion_id, msg.bici_id, msg.usuario_id
        );
        RespuestaPago {
            transaccion_id: msg.transaccion_id.to_string(),
            exito: true,
            mensaje: "Preautorización exitosa".to_string(),
        }
    }

    /// Procesa un cobro: cambia la transacción de `Preautorizada` a `Cobrada`.
    /// Si la transacción no existe (offline), la auto-crea como cobrada.
    fn handle_cobrar(&mut self, msg: &CobrarPago) -> RespuestaPago {
        let tid = msg.transaccion_id.to_string();
        if let Some(tx) = self.transacciones.get_mut(&tid) {
            match tx.estado {
                EstadoTransaccion::Cobrada => {
                    info!("Banco: transacción {tid} ya cobrada");
                    RespuestaPago {
                        transaccion_id: tid,
                        exito: true,
                        mensaje: "Transacción ya cobrada".to_string(),
                    }
                }
                EstadoTransaccion::Cancelada => {
                    info!("Banco: transacción {tid} cancelada, no se puede cobrar");
                    RespuestaPago {
                        transaccion_id: tid,
                        exito: false,
                        mensaje: "Transacción cancelada".to_string(),
                    }
                }
                EstadoTransaccion::Preautorizada => {
                    let ahora = timestamp_secs();
                    if ahora == 0 {
                        error!(
                            "{}",
                            ProcesadorPagosError::SystemTime(
                                "No se pudo obtener timestamp para cobro".into()
                            )
                        );
                    }
                    tx.estado = EstadoTransaccion::Cobrada;
                    tx.monto_cobrado = Some(msg.monto_final);
                    tx.timestamp_cobro = Some(ahora);
                    info!(
                        "Banco: transacción {} cobrada (monto {})",
                        tid, msg.monto_final
                    );
                    RespuestaPago {
                        transaccion_id: tid,
                        exito: true,
                        mensaje: "Cobro exitoso".to_string(),
                    }
                }
            }
        } else {
            info!("Banco: transacción {tid} no encontrada, auto-creando como cobrada (offline)");
            let ahora = timestamp_secs();
            self.transacciones.insert(
                tid.clone(),
                Transaccion {
                    transaccion_id: tid.clone(),
                    usuario_id: 0,
                    bici_id: 0,
                    estacion_origen_id: msg.estacion_destino_id,
                    monto_preautorizado: msg.monto_final,
                    estado: EstadoTransaccion::Cobrada,
                    timestamp_preautorizacion: ahora,
                    monto_cobrado: Some(msg.monto_final),
                    timestamp_cobro: Some(ahora),
                },
            );
            RespuestaPago {
                transaccion_id: tid,
                exito: true,
                mensaje: "Cobro exitoso (auto-creada)".to_string(),
            }
        }
    }

    /// Procesa una cancelación: cambia la transacción al estado `Cancelada`.
    fn handle_cancelar(&mut self, msg: &CancelarPago) -> RespuestaPago {
        let tid = msg.transaccion_id.to_string();
        match self.transacciones.get_mut(&tid) {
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
        }
    }
}

impl Actor for ProcesadorPagos {
    type Context = Context<Self>;

    /// Punto de entrada del actor. Inicia el acceptor TCP para recibir conexiones entrantes.
    fn started(&mut self, ctx: &mut Self::Context) {
        let bind_addr = self.addr_tcp.clone();
        let invocador = ctx.address().recipient();
        let notificar_error = ctx.address().recipient();
        Acceptor::new(bind_addr, invocador, notificar_error).start();
        info!(
            "ProcesadorPagos: acceptor TCP iniciado en {}",
            self.addr_tcp
        );
    }
}

/// Maneja un error de conexión TCP.
impl Handler<ErrorConexion> for ProcesadorPagos {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, _ctx: &mut Self::Context) {
        log::warn!("ProcesadorPagos: error de conexión: {}", msg.error);
    }
}

/// Despacha un mensaje TCP entrante al tipo de operación correspondiente.
impl Handler<MensajeRecibido> for ProcesadorPagos {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        let handler = msg.handler.clone();
        match msg.tipo_mensaje.as_str() {
            "PreautorizarPago" => {
                if let Ok(req) = serde_json::from_str::<PreautorizarPago>(&msg.contenido) {
                    let res = self.handle_preautorizar(&req);
                    let json = serde_json::to_string(&res).unwrap_or_default();
                    handler.do_send(EnviarMensaje {
                        tipo: "RespuestaPago".to_string(),
                        contenido: json,
                        destino: String::new(),
                    });
                }
            }
            "CobrarPago" => {
                if let Ok(req) = serde_json::from_str::<CobrarPago>(&msg.contenido) {
                    let res = self.handle_cobrar(&req);
                    let json = serde_json::to_string(&res).unwrap_or_default();
                    handler.do_send(EnviarMensaje {
                        tipo: "RespuestaPago".to_string(),
                        contenido: json,
                        destino: String::new(),
                    });
                }
            }
            "CancelarPago" => {
                if let Ok(req) = serde_json::from_str::<CancelarPago>(&msg.contenido) {
                    let res = self.handle_cancelar(&req);
                    let json = serde_json::to_string(&res).unwrap_or_default();
                    handler.do_send(EnviarMensaje {
                        tipo: "RespuestaPago".to_string(),
                        contenido: json,
                        destino: String::new(),
                    });
                }
            }
            otro => {
                log::warn!("ProcesadorPagos: mensaje TCP desconocido '{otro}'");
            }
        }
    }
}

/// Procesa una solicitud de pre-autorización de pago.
impl Handler<PreautorizarPago> for ProcesadorPagos {
    type Result = MessageResult<PreautorizarPago>;

    fn handle(
        &mut self,
        msg: PreautorizarPago,
        _ctx: &mut Self::Context,
    ) -> MessageResult<PreautorizarPago> {
        MessageResult(self.handle_preautorizar(&msg))
    }
}

/// Procesa una solicitud de cobro de pago.
impl Handler<CobrarPago> for ProcesadorPagos {
    type Result = MessageResult<CobrarPago>;

    fn handle(&mut self, msg: CobrarPago, _ctx: &mut Self::Context) -> MessageResult<CobrarPago> {
        MessageResult(self.handle_cobrar(&msg))
    }
}

/// Procesa una solicitud de cancelación de pago.
impl Handler<CancelarPago> for ProcesadorPagos {
    type Result = MessageResult<CancelarPago>;

    fn handle(
        &mut self,
        msg: CancelarPago,
        _ctx: &mut Self::Context,
    ) -> MessageResult<CancelarPago> {
        MessageResult(self.handle_cancelar(&msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_crea_vacio() {
        let pp = ProcesadorPagos::new("addr".into());
        assert!(pp.transacciones.is_empty());
        assert_eq!(pp.addr_tcp, "addr");
    }

    #[test]
    fn test_preautorizar_transaccion_nueva() {
        let mut pp = ProcesadorPagos::new("addr".into());
        let msg = PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 42,
            bici_id: 7,
            estacion_origen_id: 3,
            monto: 100.0,
        };
        let res = pp.handle_preautorizar(&msg);
        assert!(res.exito);
        assert_eq!(res.transaccion_id, "1");
        let tx = pp.transacciones.get("1").unwrap();
        assert!(matches!(tx.estado, EstadoTransaccion::Preautorizada));
        assert_eq!(tx.usuario_id, 42);
        assert_eq!(tx.bici_id, 7);
        assert_eq!(tx.estacion_origen_id, 3);
        assert_eq!(tx.monto_preautorizado, 100.0);
    }

    #[test]
    fn test_preautorizar_transaccion_duplicada() {
        let mut pp = ProcesadorPagos::new("addr".into());
        let msg = PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 1,
            bici_id: 1,
            estacion_origen_id: 1,
            monto: 50.0,
        };
        let r1 = pp.handle_preautorizar(&msg);
        assert!(r1.exito);
        let r2 = pp.handle_preautorizar(&msg);
        assert!(r2.exito);
        assert_eq!(pp.transacciones.len(), 1);
    }

    #[test]
    fn test_cobrar_transaccion_preautorizada() {
        let mut pp = ProcesadorPagos::new("addr".into());
        pp.handle_preautorizar(&PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 1,
            bici_id: 1,
            estacion_origen_id: 1,
            monto: 100.0,
        });
        let res = pp.handle_cobrar(&CobrarPago {
            transaccion_id: 1,
            monto_final: 80.0,
            estacion_destino_id: 2,
            timestamp_devolucion: 2000,
        });
        assert!(res.exito);
        assert_eq!(res.mensaje, "Cobro exitoso");
        let tx = pp.transacciones.get("1").unwrap();
        assert!(matches!(tx.estado, EstadoTransaccion::Cobrada));
        assert_eq!(tx.monto_cobrado, Some(80.0));
    }

    #[test]
    fn test_cobrar_transaccion_ya_cobrada() {
        let mut pp = ProcesadorPagos::new("addr".into());
        pp.handle_preautorizar(&PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 1,
            bici_id: 1,
            estacion_origen_id: 1,
            monto: 100.0,
        });
        let cobro = CobrarPago {
            transaccion_id: 1,
            monto_final: 80.0,
            estacion_destino_id: 2,
            timestamp_devolucion: 2000,
        };
        pp.handle_cobrar(&cobro);
        let res = pp.handle_cobrar(&cobro);
        assert!(res.exito);
        assert_eq!(res.mensaje, "Transacción ya cobrada");
    }

    #[test]
    fn test_cobrar_transaccion_cancelada_falla() {
        let mut pp = ProcesadorPagos::new("addr".into());
        pp.handle_preautorizar(&PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 1,
            bici_id: 1,
            estacion_origen_id: 1,
            monto: 100.0,
        });
        pp.handle_cancelar(&CancelarPago { transaccion_id: 1 });
        let res = pp.handle_cobrar(&CobrarPago {
            transaccion_id: 1,
            monto_final: 80.0,
            estacion_destino_id: 2,
            timestamp_devolucion: 2000,
        });
        assert!(!res.exito);
        assert_eq!(res.mensaje, "Transacción cancelada");
    }

    #[test]
    fn test_cobrar_transaccion_inexistente_autocrea() {
        let mut pp = ProcesadorPagos::new("addr".into());
        let res = pp.handle_cobrar(&CobrarPago {
            transaccion_id: 99,
            monto_final: 50.0,
            estacion_destino_id: 5,
            timestamp_devolucion: 3000,
        });
        assert!(res.exito);
        assert_eq!(res.mensaje, "Cobro exitoso (auto-creada)");
        let tx = pp.transacciones.get("99").unwrap();
        assert!(matches!(tx.estado, EstadoTransaccion::Cobrada));
    }

    #[test]
    fn test_cancelar_transaccion_existente() {
        let mut pp = ProcesadorPagos::new("addr".into());
        pp.handle_preautorizar(&PreautorizarPago {
            transaccion_id: 1,
            usuario_id: 1,
            bici_id: 1,
            estacion_origen_id: 1,
            monto: 100.0,
        });
        let res = pp.handle_cancelar(&CancelarPago { transaccion_id: 1 });
        assert!(res.exito);
        assert_eq!(res.mensaje, "Cancelación exitosa");
        let tx = pp.transacciones.get("1").unwrap();
        assert!(matches!(tx.estado, EstadoTransaccion::Cancelada));
    }

    #[test]
    fn test_cancelar_transaccion_inexistente_falla() {
        let mut pp = ProcesadorPagos::new("addr".into());
        let res = pp.handle_cancelar(&CancelarPago { transaccion_id: 999 });
        assert!(!res.exito);
        assert_eq!(res.mensaje, "Transacción no encontrada");
    }

    #[test]
    fn test_preautorizar_luego_cancelar() {
        let mut pp = ProcesadorPagos::new("addr".into());
        pp.handle_preautorizar(&PreautorizarPago {
            transaccion_id: 10,
            usuario_id: 5,
            bici_id: 3,
            estacion_origen_id: 2,
            monto: 75.0,
        });
        let res = pp.handle_cancelar(&CancelarPago { transaccion_id: 10 });
        assert!(res.exito);
        let tx = pp.transacciones.get("10").unwrap();
        assert!(matches!(tx.estado, EstadoTransaccion::Cancelada));
        let res2 = pp.handle_cobrar(&CobrarPago {
            transaccion_id: 10,
            monto_final: 75.0,
            estacion_destino_id: 2,
            timestamp_devolucion: 4000,
        });
        assert!(!res2.exito);
    }
}

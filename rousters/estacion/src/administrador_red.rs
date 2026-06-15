#![allow(clippy::manual_unwrap_or_default)]
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use common::{CobroPendiente, EntradaLog, EstadoBici, LockLiberado, OperacionPendiente, PedirLockLog, LiberarLockLog, RespuestaLockLog, PreautorizarPago, CobrarPago, RespuestaPago, timestamp_secs, TipoEvento};
use log::{info, warn};
use network::{conectar, EnviarMensaje, MensajeRecibido, CommunicationHandler, ErrorConexion};
use std::collections::{HashMap, VecDeque};

use crate::estacion::EstacionActor;

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarRobo {
    #[allow(dead_code)]
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub entrada: EntradaLog,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConectarCoordinador {
    pub addr_tcp: String,
}

#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct SolicitarAlquilerCompleto {
    pub usuario_id: u32,
    pub bici_id: u32,
    #[allow(dead_code)]
    pub slot_id: u32,
    pub transaccion_id: String,
    pub monto_preautorizado: f64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarAlLider {
    pub tipo: String,
    pub contenido: String,
}

#[derive(Message)]
#[rtype(result = "()")]
#[allow(dead_code)]
pub struct SolicitarDevolucionCompleto {
    pub usuario_id: u32,
    pub bici_id: u32,
    pub slot_id: u32,
    pub transaccion_id: String,
}

/// Operación local a la espera de la confirmación del banco.
/// El discriminante nos dice qué `EntradaLog` construir cuando  llega `RespuestaPago`.
enum OperacionEnCurso {
    Alquiler(SolicitarAlquilerCompleto),
    Devolucion(SolicitarDevolucionCompleto),
}

impl OperacionEnCurso {
    fn bici_id(&self) -> u32 {
        match self {
            OperacionEnCurso::Alquiler(m) => m.bici_id,
            OperacionEnCurso::Devolucion(m) => m.bici_id,
        }
    }

    fn a_entrada(&self, estacion_id: u32) -> EntradaLog {
    match self {
        OperacionEnCurso::Alquiler(m) => EntradaLog {
            operacion_id: format!("alquiler-{}-{}", m.bici_id,
                                  m.transaccion_id),
            tipo: TipoEvento::Alquiler,
            bici_id: m.bici_id,
            usuario_id: m.usuario_id,
            estacion_id,
            timestamp: timestamp_secs(),
            monto: Some(m.monto_preautorizado),
        },
        OperacionEnCurso::Devolucion(m) => EntradaLog {
            operacion_id: format!("devolucion-{}-{}",
                                  m.bici_id, m.transaccion_id),
            tipo: TipoEvento::Devolucion,
            bici_id: m.bici_id,
            usuario_id: m.usuario_id,
            estacion_id,
            timestamp: timestamp_secs(),
            monto: Some(0.0),
        },
    }
}
}


/// Actor interno de la estación que gestiona toda comunicación externa.
pub struct AdministradorRed {
    #[allow(dead_code)]
    pub(crate) addr_estacion: Addr<EstacionActor>,
    pub(crate) addr_lider: Option<String>,
    pub(crate) addr_banco: String,
    pub(crate) cola_pendientes: VecDeque<OperacionPendiente>,
    pub(crate) cola_cobros: VecDeque<CobroPendiente>,
    pub(crate) mensajes_pendientes_lider: VecDeque<(String, String)>,
    pub(crate) conectado_coordinador: bool,
    pub(crate) conectado_banco: bool,
    pub id_estacion: u32,
    handler_coordinador: Option<Addr<CommunicationHandler>>,
    handler_banco: Option<Addr<CommunicationHandler>>,
    pendiente_pago: Option<OperacionEnCurso>,
}

impl AdministradorRed {
    pub fn new(addr_estacion: Addr<EstacionActor>, addr_banco: String, id_estacion: u32) -> Self {
        Self {
            addr_estacion,
            addr_lider: None,
            addr_banco,
            id_estacion,
            cola_pendientes: VecDeque::new(),
            cola_cobros: VecDeque::new(),
            mensajes_pendientes_lider: VecDeque::new(),
            conectado_coordinador: false,
            conectado_banco: false,
            handler_coordinador: None,
            handler_banco: None,
            pendiente_pago: None,
        }
    }

    fn enviar_al_banco(&self, tipo: &str, contenido: String) {
        if let Some(ref handler) = self.handler_banco {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido,
                destino: String::new(),
            });
        } else {
            warn!("AdministradorRed: sin conexión al banco, no se puede enviar {}", tipo);
        }
    }

    fn enviar_al_coordinador(&self, tipo: &str, contenido: String) {
        if let Some(ref handler) = self.handler_coordinador {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido,
                destino: String::new(),
            });
        } else {
            warn!("AdministradorRed: sin conexión al coordinador, no se puede enviar {}", tipo);
        }
    }
}

impl Actor for AdministradorRed {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        // Conectar al banco
        let banco_addr = self.addr_banco.clone();
        let admin_red = ctx.address();
        actix::spawn(async move {
            info!("AdministradorRed: conectando al banco en {}", banco_addr);
            match conectar(&banco_addr, admin_red.clone().recipient(), admin_red.clone().recipient()).await {
                Ok(handler) => {
                    admin_red.do_send(BancoConectado(handler));
                }
                Err(e) => {
                    warn!("AdministradorRed: no se pudo conectar al banco: {}", e);
                }
            }
        });
    }
}

struct BancoConectado(Addr<CommunicationHandler>);

impl actix::Message for BancoConectado {
    type Result = ();
}

impl Handler<BancoConectado> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: BancoConectado, _ctx: &mut Self::Context) {
        self.handler_banco = Some(msg.0);
        self.conectado_banco = true;
        info!("AdministradorRed: conectado al banco");
    }
}

impl Handler<ConectarCoordinador> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: ConectarCoordinador, ctx: &mut Self::Context) {
        if self.addr_lider.as_deref() == Some(&msg.addr_tcp) && self.conectado_coordinador {
            return;
        }
        self.addr_lider = Some(msg.addr_tcp.clone());
        let lider_addr = msg.addr_tcp.clone();
        let admin_red = ctx.address();
        actix::spawn(async move {
            info!("AdministradorRed: conectando al líder en {}", lider_addr);
            match conectar(&lider_addr, admin_red.clone().recipient(), admin_red.clone().recipient()).await {
                Ok(handler) => {
                    admin_red.do_send(CoordinadorConectado(handler));
                }
                Err(e) => {
                    warn!("AdministradorRed: no se pudo conectar al líder {}: {}", lider_addr, e);
                }
            }
        });
    }
}

struct CoordinadorConectado(Addr<CommunicationHandler>);

impl actix::Message for CoordinadorConectado {
    type Result = ();
}

impl Handler<CoordinadorConectado> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: CoordinadorConectado, _ctx: &mut Self::Context) {
        self.handler_coordinador = Some(msg.0);
        self.conectado_coordinador = true;
        while let Some((tipo, contenido)) = self.mensajes_pendientes_lider.pop_front() {
            self.enviar_al_coordinador(&tipo, contenido);
        }
        info!("AdministradorRed: conectado al coordinador");
        self.procesar_cola_pendientes();
    }
}

impl Handler<ErrorConexion> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, _ctx: &mut Self::Context) {
        log::warn!("AdministradorRed: error de conexión: {}", msg.error);
    }
}

impl Handler<MensajeRecibido> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        match msg.tipo_mensaje.as_str() {
            "RespuestaPago" => {
                info!("AdministradorRed: recibida RespuestaPago");
                let resp = match serde_json::from_str::<RespuestaPago>(&msg.contenido) {
                    Ok(r) => r,
                    Err(e) => {
                        warn!("AdministradorRed: RespuestaPago inválida: {}", e);
                        return;
                    }
                };
                let operacion = match self.pendiente_pago.take() {
                    Some(op) => op,
                    None => {
                        warn!("AdministradorRed: RespuestaPago sin operación pendiente");
                        return;
                    }
                };
                if !resp.exito {
                    warn!("AdministradorRed: pago rechazado ({}), abortando bici {}",
                        resp.mensaje, operacion.bici_id());
                    return;
                }
                self.cola_pendientes.push_back(OperacionPendiente {
                    operacion_id: 0,
                    nueva_entrada: operacion.a_entrada(self.id_estacion),
                    reintentos: 0,
                });
                self.procesar_cola_pendientes();
            }
            "RespuestaLockLog" => {
                if let Ok(resp) = serde_json::from_str::<RespuestaLockLog>(&msg.contenido) {
                    self.handle_respuesta_lock_log(resp);
                }
            }
            "LockLiberado" => {
                if let Ok(resp) = serde_json::from_str::<LockLiberado>(&msg.contenido) {
                    self.handle_lock_liberado(resp);
                }
            }
            "VecinasExistentes" => {
                info!("AdministradorRed: recibidas {} vecinas existentes",
                    match serde_json::from_str::<common::VecinasExistentes>(&msg.contenido) {
                        Ok(v) => v.vecinas.len(),
                        Err(_) => 0,
                    });
            }
            otro => {
                log::warn!("AdministradorRed: mensaje TCP desconocido '{}'", otro);
            }
        }
    }
}

impl Handler<RegistrarRobo> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: RegistrarRobo, _ctx: &mut Self::Context) {
        info!(
            "AdministradorRed: robo recibido para bici {} (op: {}). Pendiente de envío al coordinador.",
            msg.entrada.bici_id,
            msg.entrada.operacion_id,
        );

        self.cola_pendientes.push_back(OperacionPendiente {
            operacion_id: 0,
            nueva_entrada: msg.entrada,
            reintentos: 0,
        });

        if self.conectado_coordinador {
            self.procesar_cola_pendientes();
        }
    }
}

impl Handler<SolicitarAlquilerCompleto> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: SolicitarAlquilerCompleto, _ctx: &mut Self::Context) {
        info!("AdministradorRed: iniciando flujo de alquiler para bici {}", msg.bici_id);
        // 1. Preautorizar pago (serializamos antes de mover `msg` al pendiente)
        let json = match serde_json::to_string(&PreautorizarPago {
            transaccion_id: 0,
            usuario_id: msg.usuario_id,
            bici_id: msg.bici_id,
            estacion_origen_id: self.id_estacion,
            monto: msg.monto_preautorizado,
        }) {
            Ok(s) => s,
            Err(_) => String::new(),
        };
        self.enviar_al_banco("PreautorizarPago", json);
        // 2. Recordar la operación hasta que el banco confirme el pago
        self.pendiente_pago = Some(OperacionEnCurso::Alquiler(msg));
    }
}

impl Handler<SolicitarDevolucionCompleto> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: SolicitarDevolucionCompleto, _ctx: &mut Self::Context) {
        info!("AdministradorRed: iniciando flujo de devolución para bici {}", msg.bici_id);
        let json = match serde_json::to_string(&CobrarPago {
            transaccion_id: 0,
            monto_final: 0.0,
            estacion_destino_id: self.id_estacion,
            timestamp_devolucion: timestamp_secs(),
        }) {
            Ok(s) => s,
            Err(_) => String::new(),
        };
        self.enviar_al_banco("CobrarPago", json);
        self.pendiente_pago = Some(OperacionEnCurso::Devolucion(msg));
    }
}

impl Handler<EnviarAlLider> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: EnviarAlLider, _ctx: &mut Self::Context) {
        if self.conectado_coordinador && self.handler_coordinador.is_some(){
            self.enviar_al_coordinador(&msg.tipo, msg.contenido);
        } else {
            self.mensajes_pendientes_lider.push_back((msg.tipo, msg.contenido));
        }
    }
}
impl AdministradorRed {
    fn procesar_cola_pendientes(&mut self) {
        while let Some(op) = self.cola_pendientes.front() {
            if let Some(ref handler) = self.handler_coordinador {
                let op_id = op.nueva_entrada.operacion_id.clone();
                handler.do_send(EnviarMensaje {
                    tipo: "PedirLockLog".to_string(),
                    contenido: match serde_json::to_string(&PedirLockLog {
                        estacion_id: self.id_estacion,
                        operacion_id: op_id.clone(),
                    }) {
                        Ok(s) => s,
                        Err(_) => String::new(),
                    },
                    destino: String::new(),
                });
                info!("AdministradorRed: solicitando lock para operación {}", op_id);
                return;
            }
        }
    }

    #[allow(dead_code)]
    fn procesar_cola_cobros(&mut self) {
        while let Some(cobro) = self.cola_cobros.front() {
            if let Some(ref handler) = self.handler_banco {
                handler.do_send(EnviarMensaje {
                    tipo: "CobrarPago".to_string(),
                    contenido: match serde_json::to_string(&cobro) {
                        Ok(s) => s,
                        Err(_) => String::new(),
                    },
                    destino: String::new(),
                });
                return;
            }
        }
    }

    fn handle_respuesta_lock_log(&mut self, msg: RespuestaLockLog) {
        if msg.otorgado {
            info!("AdministradorRed: lock otorgado para operación {}", msg.operacion_id);
            if let Some(op) = self.cola_pendientes.pop_front() {
                self.enviar_al_coordinador("LiberarLockLog", match serde_json::to_string(&LiberarLockLog {
                    estacion_id: self.id_estacion,
                    operacion_id: msg.operacion_id.clone(),
                    estado_actualizado: msg.estado_actual.clone(),
                    nueva_entrada: op.nueva_entrada,
                }) {
                    Ok(s) => s,
                    Err(_) => String::new(),
                });
            }
        } else {
            info!("AdministradorRed: lock no disponible para operación {}, encolado", msg.operacion_id);
        }
    }

    fn handle_lock_liberado(&mut self, msg: LockLiberado) {
        info!("AdministradorRed: lock liberado para operación {}, éxito={}", msg.operacion_id, msg.exito);
        self.procesar_cola_pendientes();
    }
}

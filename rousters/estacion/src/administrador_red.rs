#![allow(clippy::manual_unwrap_or_default)]
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use common::{
    messages::{
        CobrarPago, LiberarLockLog, LockLiberado, PedirLockLog, PreautorizarPago, RespuestaLockLog,
        RespuestaPago, VecinasExistentes,
    },
    timestamp_secs,
    types::{CobroPendiente, EntradaLog, EstadoBici, OperacionPendiente, TipoEvento},
};
use log::{info, warn};
use network::{CommunicationHandler, EnviarMensaje, ErrorConexion, MensajeRecibido, conectar};
use std::collections::{HashMap, VecDeque};

use crate::estacion::EstacionActor;
use crate::persistencia::AlmacenLocal;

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

#[derive(Message)]
#[rtype(result = "()")]
pub struct ToggleConexion {
    pub conectado: bool,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct MostrarEstadoRed;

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
                operacion_id: format!("alquiler-{}-{}", m.bici_id, m.transaccion_id),
                tipo: TipoEvento::Alquiler,
                bici_id: m.bici_id,
                usuario_id: m.usuario_id,
                estacion_id,
                timestamp: timestamp_secs(),
                monto: Some(m.monto_preautorizado),
            },
            OperacionEnCurso::Devolucion(m) => EntradaLog {
                operacion_id: format!("devolucion-{}-{}", m.bici_id, m.transaccion_id),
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
    coordinadores: Vec<String>,
    almacen_local: Option<AlmacenLocal>,
}

impl AdministradorRed {
    pub fn new(
        addr_estacion: Addr<EstacionActor>,
        addr_banco: String,
        id_estacion: u32,
        coordinadores: Vec<String>,
    ) -> Self {
        let mut cola_pendientes = VecDeque::new();
        let almacen_local = AlmacenLocal::new(id_estacion).ok();
        if let Some(ref almacen) = almacen_local {
            for linea in almacen.obtener_pendientes() {
                if let Ok(op) = serde_json::from_str::<OperacionPendiente>(&linea) {
                    cola_pendientes.push_back(op);
                }
            }
        }
        Self {
            addr_estacion,
            addr_lider: None,
            addr_banco,
            id_estacion,
            cola_pendientes,
            cola_cobros: VecDeque::new(),
            mensajes_pendientes_lider: VecDeque::new(),
            conectado_coordinador: false,
            conectado_banco: false,
            handler_coordinador: None,
            handler_banco: None,
            pendiente_pago: None,
            coordinadores,
            almacen_local,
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
            warn!(
                "AdministradorRed: sin conexión al banco, no se puede enviar {}",
                tipo
            );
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
            warn!(
                "AdministradorRed: sin conexión al coordinador, no se puede enviar {}",
                tipo
            );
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
            match conectar(
                &banco_addr,
                admin_red.clone().recipient(),
                admin_red.clone().recipient(),
            )
            .await
            {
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

/// Registra el handler de conexión al banco y procesa cobros pendientes.
impl Handler<BancoConectado> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: BancoConectado, _ctx: &mut Self::Context) {
        self.handler_banco = Some(msg.0);
        self.conectado_banco = true;
        info!(
            "AdministradorRed: conectado al banco, {} cobros pendientes",
            self.cola_cobros.len()
        );
        self.procesar_cola_cobros();
    }
}

/// Conecta al líder del clúster de coordinadores.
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
            match conectar(
                &lider_addr,
                admin_red.clone().recipient(),
                admin_red.clone().recipient(),
            )
            .await
            {
                Ok(handler) => {
                    admin_red.do_send(CoordinadorConectado(handler));
                }
                Err(e) => {
                    warn!(
                        "AdministradorRed: no se pudo conectar al líder {}: {}",
                        lider_addr, e
                    );
                }
            }
        });
    }
}

struct CoordinadorConectado(Addr<CommunicationHandler>);

impl actix::Message for CoordinadorConectado {
    type Result = ();
}

/// Registra el handler de conexión al coordinador y envía mensajes pendientes.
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

/// Maneja la pérdida de conexión con el coordinador o el banco.
impl Handler<ErrorConexion> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, ctx: &mut Self::Context) {
        let es_coordinador = self.handler_coordinador.as_ref() == Some(&msg.handler);
        if es_coordinador {
            self.handler_coordinador = None;
            self.conectado_coordinador = false;
            log::warn!(
                "AdministradorRed: conexión con coordinador perdida: {}",
                msg.error
            );

            // Intentar reconectar con el primer coordinador para descubrir el nuevo líder
            let admin_red = ctx.address();
            if let Some(coord_addr) = self.coordinadores.first().cloned() {
                actix::spawn(async move {
                    match conectar(
                        &coord_addr,
                        admin_red.clone().recipient(),
                        admin_red.recipient(),
                    )
                    .await
                    {
                        Ok(handler) => {
                            handler.do_send(EnviarMensaje {
                                tipo: "QuienEsLider".to_string(),
                                contenido: "{}".to_string(),
                                destino: String::new(),
                            });
                            log::info!("AdministradorRed: QuienEsLider enviado a {}", coord_addr);
                        }
                        Err(e) => {
                            log::error!(
                                "AdministradorRed: no se pudo reconectar con {}: {}",
                                coord_addr,
                                e
                            );
                        }
                    }
                });
            }
        } else {
            self.handler_banco = None;
            self.conectado_banco = false;
            log::warn!(
                "AdministradorRed: conexión con banco perdida: {}",
                msg.error
            );
        }
    }
}

/// Despacha un mensaje TCP entrante (respuestas de pago, lock, vecinas).
impl Handler<MensajeRecibido> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        match msg.tipo_mensaje.as_str() {
            "RespuestaPago" => {
                let resp = match serde_json::from_str::<RespuestaPago>(&msg.contenido) {
                    Ok(r) => r,
                    Err(e) => {
                        warn!("AdministradorRed: RespuestaPago inválida: {}", e);
                        return;
                    }
                };
                info!(
                    "AdministradorRed: RespuestaPago tx {} éxito={}",
                    resp.transaccion_id, resp.exito
                );
                // Podría venir del online path (pendiente_pago) o del offline (cola_cobros)
                match self.pendiente_pago.take() {
                    Some(operacion) => {
                        if !resp.exito {
                            warn!(
                                "AdministradorRed: pago rechazado ({}), abortando bici {}",
                                resp.mensaje,
                                operacion.bici_id()
                            );
                            return;
                        }
                        self.cola_pendientes.push_back(OperacionPendiente {
                            nueva_entrada: operacion.a_entrada(self.id_estacion),
                            reintentos: 0,
                        });
                        self.procesar_cola_pendientes();
                    }
                    None => {
                        // Cobro desde cola_cobros (offline devolución)
                        self.cola_cobros.pop_front();
                        info!(
                            "AdministradorRed: cobro pendiente procesado, {} restantes",
                            self.cola_cobros.len()
                        );
                        if !resp.exito {
                            warn!(
                                "AdministradorRed: cobro falló ({}), reintentando",
                                resp.mensaje
                            );
                        }
                        self.procesar_cola_cobros();
                    }
                }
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
                info!(
                    "AdministradorRed: recibidas {} vecinas existentes",
                    match serde_json::from_str::<VecinasExistentes>(&msg.contenido) {
                        Ok(v) => v.vecinas.len(),
                        Err(_) => 0,
                    }
                );
            }
            otro => {
                log::warn!("AdministradorRed: mensaje TCP desconocido '{}'", otro);
            }
        }
    }
}

/// Registra un evento de robo de bicicleta y lo encola para su envío al coordinador.
impl Handler<RegistrarRobo> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: RegistrarRobo, _ctx: &mut Self::Context) {
        info!(
            "AdministradorRed: robo recibido para bici {} (op: {}). Pendiente de envío al coordinador.",
            msg.entrada.bici_id, msg.entrada.operacion_id,
        );

        let op = OperacionPendiente {
            nueva_entrada: msg.entrada,
            reintentos: 0,
        };

        if let Some(ref mut almacen) = self.almacen_local
            && let Ok(linea) = serde_json::to_string(&op)
        {
            let _ = almacen.agregar_pendiente(&linea);
        }

        self.cola_pendientes.push_back(op);

        if self.conectado_coordinador {
            self.procesar_cola_pendientes();
        }
    }
}

/// Inicia el flujo completo de alquiler (preautorización + solicitud de lock).
impl Handler<SolicitarAlquilerCompleto> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: SolicitarAlquilerCompleto, _ctx: &mut Self::Context) {
        info!(
            "AdministradorRed: iniciando flujo de alquiler para bici {}",
            msg.bici_id
        );
        if self.conectado_banco && self.handler_banco.is_some() {
            // Modo online: enviar preautorización al banco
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
            self.pendiente_pago = Some(OperacionEnCurso::Alquiler(msg));
        } else {
            // Modo offline: encolar directamente, saltando preautorización
            info!(
                "AdministradorRed: modo offline, encolando alquiler bici {} sin preautorizar",
                msg.bici_id
            );
            self.cola_pendientes.push_back(OperacionPendiente {
                nueva_entrada: OperacionEnCurso::Alquiler(msg).a_entrada(self.id_estacion),
                reintentos: 0,
            });
            if self.conectado_coordinador && self.handler_coordinador.is_some() {
                self.procesar_cola_pendientes();
            }
        }
    }
}

/// Inicia el flujo completo de devolución (cobro + solicitud de lock).
impl Handler<SolicitarDevolucionCompleto> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: SolicitarDevolucionCompleto, _ctx: &mut Self::Context) {
        info!(
            "AdministradorRed: iniciando flujo de devolución para bici {}",
            msg.bici_id
        );
        if self.conectado_banco && self.handler_banco.is_some() {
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
        } else {
            // Modo offline: encolar cobro pendiente + operación
            info!(
                "AdministradorRed: modo offline, encolando devolución bici {} (cobro pendiente)",
                msg.bici_id
            );
            self.cola_cobros.push_back(CobroPendiente {
                transaccion_id: 0,
                monto_final: 0.0,
                reintentos: 0,
            });
            self.cola_pendientes.push_back(OperacionPendiente {
                nueva_entrada: OperacionEnCurso::Devolucion(msg).a_entrada(self.id_estacion),
                reintentos: 0,
            });
        }
    }
}

/// Envía un mensaje al líder, o lo encola si no hay conexión activa.
impl Handler<EnviarAlLider> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: EnviarAlLider, _ctx: &mut Self::Context) {
        if self.conectado_coordinador && self.handler_coordinador.is_some() {
            self.enviar_al_coordinador(&msg.tipo, msg.contenido);
        } else {
            self.mensajes_pendientes_lider
                .push_back((msg.tipo, msg.contenido));
        }
    }
}

/// Alterna la conexión simulada con el banco y el coordinador.
impl Handler<ToggleConexion> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, msg: ToggleConexion, ctx: &mut Self::Context) {
        if msg.conectado {
            let banco_addr = self.addr_banco.clone();
            let admin_red = ctx.address();
            actix::spawn(async move {
                info!("AdministradorRed: reconectando al banco en {}", banco_addr);
                match conectar(
                    &banco_addr,
                    admin_red.clone().recipient(),
                    admin_red.clone().recipient(),
                )
                .await
                {
                    Ok(handler) => {
                        admin_red.do_send(BancoConectado(handler));
                    }
                    Err(e) => {
                        warn!("AdministradorRed: error reconectando al banco: {}", e);
                    }
                }
            });
            if let Some(ref lider_addr) = self.addr_lider.clone() {
                let admin_red = ctx.address();
                let lider = lider_addr.clone();
                actix::spawn(async move {
                    info!("AdministradorRed: reconectando al líder en {}", lider);
                    match conectar(
                        &lider,
                        admin_red.clone().recipient(),
                        admin_red.clone().recipient(),
                    )
                    .await
                    {
                        Ok(handler) => {
                            admin_red.do_send(CoordinadorConectado(handler));
                        }
                        Err(e) => {
                            warn!("AdministradorRed: error reconectando al líder: {}", e);
                        }
                    }
                });
            }
            info!("AdministradorRed: reconexión iniciada");
        } else {
            self.handler_coordinador = None;
            self.handler_banco = None;
            self.conectado_coordinador = false;
            self.conectado_banco = false;
            info!(
                "AdministradorRed: SIMULANDO DESCONEXIÓN — handlers liberados, tráfico bloqueado"
            );
        }
    }
}

/// Muestra el estado actual de las conexiones de red por consola.
impl Handler<MostrarEstadoRed> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, _msg: MostrarEstadoRed, _ctx: &mut Self::Context) {
        info!("============================================");
        info!("  ADMINISTRADOR RED — ESTADO");
        info!("  Conectado coordinador: {}", self.conectado_coordinador);
        info!("  Conectado banco: {}", self.conectado_banco);
        info!(
            "  Cola pendientes (lock log): {}",
            self.cola_pendientes.len()
        );
        info!("  Cola cobros: {}", self.cola_cobros.len());
        info!(
            "  Mensajes pendientes líder: {}",
            self.mensajes_pendientes_lider.len()
        );
        info!("  Líder actual: {:?}", self.addr_lider);
        info!("============================================");
    }
}

impl AdministradorRed {
    fn procesar_cola_pendientes(&mut self) {
        if self.handler_coordinador.is_none() {
            return;
        }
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
                info!(
                    "AdministradorRed: solicitando lock para operación {}",
                    op_id
                );
                return;
            }
        }
    }

    fn procesar_cola_cobros(&mut self) {
        while let Some(cobro) = self.cola_cobros.front() {
            if let Some(ref handler) = self.handler_banco {
                let json = match serde_json::to_string(&CobrarPago {
                    transaccion_id: cobro.transaccion_id,
                    monto_final: cobro.monto_final,
                    estacion_destino_id: self.id_estacion,
                    timestamp_devolucion: timestamp_secs(),
                }) {
                    Ok(s) => s,
                    Err(_) => String::new(),
                };
                handler.do_send(EnviarMensaje {
                    tipo: "CobrarPago".to_string(),
                    contenido: json,
                    destino: String::new(),
                });
                return;
            }
        }
    }

    fn handle_respuesta_lock_log(&mut self, msg: RespuestaLockLog) {
        if msg.otorgado {
            info!(
                "AdministradorRed: lock otorgado para operación {}",
                msg.operacion_id
            );
            if let Some(op) = self.cola_pendientes.pop_front() {
                if let Some(ref mut almacen) = self.almacen_local
                    && let Ok(linea) = serde_json::to_string(&op)
                {
                    let _ = almacen.remover_pendiente(&linea);
                }
                self.enviar_al_coordinador(
                    "LiberarLockLog",
                    match serde_json::to_string(&LiberarLockLog {
                        estacion_id: self.id_estacion,
                        operacion_id: msg.operacion_id.clone(),
                        estado_actualizado: msg.estado_actual.clone(),
                        nueva_entrada: op.nueva_entrada,
                    }) {
                        Ok(s) => s,
                        Err(_) => String::new(),
                    },
                );
            }
        } else {
            info!(
                "AdministradorRed: lock no disponible para operación {}, encolado",
                msg.operacion_id
            );
        }
    }

    fn handle_lock_liberado(&mut self, msg: LockLiberado) {
        info!(
            "AdministradorRed: lock liberado para operación {}, éxito={}",
            msg.operacion_id, msg.exito
        );
        self.procesar_cola_pendientes();
    }
}

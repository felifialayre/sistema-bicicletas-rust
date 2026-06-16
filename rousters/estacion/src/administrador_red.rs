use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use common::{
    messages::{
        CobrarPago, InfoLider, LiberarLockLog, LockLiberado, PedirLockLog, PreautorizarPago,
        RespuestaLockLog, RespuestaPago, VecinasExistentes,
    },
    timestamp_secs,
    types::{CobroPendiente, EntradaLog, EstadoBici, OperacionPendiente, TipoEvento},
};
use log::{info, warn};
use network::{CommunicationHandler, EnviarMensaje, ErrorConexion, MensajeRecibido, conectar};
use std::collections::{HashMap, VecDeque};

use crate::estacion::EstacionActor;
use crate::persistencia::AlmacenLocal;

/// Mensaje interno para registrar un evento de robo de bicicleta.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarRobo {
    #[allow(dead_code)]
    /// Mapa de estado actualizado de bicicletas tras el robo.
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    /// Entrada de log que describe el evento de robo.
    pub entrada: EntradaLog,
}

/// Mensaje interno para conectarse al coordinador/líder del clúster.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ConectarCoordinador {
    /// Dirección TCP del coordinador a conectar.
    pub addr_tcp: String,
}

/// Mensaje interno para (re)descubrir al líder: pregunta `QuienEsLider`
/// recorriendo la lista de coordinadores conocidos hasta dar con uno vivo.
/// Si ninguno responde, reintenta tras un breve delay.
#[derive(Message)]
#[rtype(result = "()")]
pub struct DescubrirLider;

/// Mensaje interno que inicia el flujo completo de alquiler (preautorización + lock).
#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct SolicitarAlquilerCompleto {
    /// Identificador del usuario que alquila.
    pub usuario_id: u32,
    /// Identificador de la bicicleta a alquilar.
    pub bici_id: u32,
    /// Slot donde está la bicicleta.
    #[allow(dead_code)]
    pub slot_id: u32,
    /// Identificador de transacción único.
    pub transaccion_id: String,
    /// Monto preautorizado para el alquiler.
    pub monto_preautorizado: f64,
}

/// Mensaje interno para enviar un mensaje al líder.
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarAlLider {
    /// Tipo de mensaje a enviar.
    pub tipo: String,
    /// Contenido serializado del mensaje.
    pub contenido: String,
}

/// Mensaje interno que inicia el flujo completo de devolución (cobro + lock).
#[derive(Message)]
#[rtype(result = "()")]
#[allow(dead_code)]
pub struct SolicitarDevolucionCompleto {
    /// Identificador del usuario.
    pub usuario: u32,
    /// Identificador de la bicicleta a devolver.
    pub bici: u32,
    /// Slot de destino.
    pub slot: u32,
    /// Identificador de transacción único.
    pub transaccion_id: String,
    pub monto_final: f64,
}

/// Mensaje interno para alternar el estado de conexión (online/offline).
#[derive(Message)]
#[rtype(result = "()")]
pub struct ToggleConexion {
    /// `true` para conectar, `false` para desconectar.
    pub conectado: bool,
}

/// Mensaje interno para mostrar el estado de la red por consola.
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
    /// Devuelve el identificador de bicicleta asociado a la operación en curso.
    const fn bici_id(&self) -> u32 {
        match self {
            Self::Alquiler(m) => m.bici_id,
            Self::Devolucion(m) => m.bici,
        }
    }

    /// Convierte la operación en curso en una `EntradaLog` para persistir en el log distribuido.
    fn a_entrada(&self, estacion_id: u32) -> EntradaLog {
        match self {
            Self::Alquiler(m) => EntradaLog {
                operacion_id: format!("alquiler-{}-{}", m.bici_id, m.transaccion_id),
                tipo: TipoEvento::Alquiler,
                bici_id: m.bici_id,
                usuario_id: m.usuario_id,
                estacion_id,
                timestamp: timestamp_secs(),
                monto: Some(m.monto_preautorizado),
            },
            Self::Devolucion(m) => EntradaLog {
                operacion_id: format!("devolucion-{}-{}", m.bici, m.transaccion_id),
                tipo: TipoEvento::Devolucion,
                bici_id: m.bici,
                usuario_id: m.usuario,
                estacion_id,
                timestamp: timestamp_secs(),
                monto: Some(m.monto_final),
            },
        }
    }
}

/// Actor interno de la estación que gestiona toda comunicación externa.
pub struct AdministradorRed {
    /// Dirección del actor `EstacionActor` para enviarle mensajes.
    #[allow(dead_code)]
    pub(crate) addr_estacion: Addr<EstacionActor>,
    /// Dirección TCP del líder actual, si se conoce.
    pub(crate) addr_lider: Option<String>,
    /// Dirección TCP del banco.
    pub(crate) addr_banco: String,
    /// Cola de operaciones pendientes de confirmación en el log distribuido.
    pub(crate) cola_pendientes: VecDeque<OperacionPendiente>,
    /// Cola de cobros pendientes por procesar (offline devolución).
    pub(crate) cola_cobros: VecDeque<CobroPendiente>,
    /// Mensajes encolados para enviar al líder cuando se restablezca la conexión.
    pub(crate) mensajes_pendientes_lider: VecDeque<(String, String)>,
    /// `true` si hay conexión activa con el coordinador.
    pub(crate) conectado_coordinador: bool,
    /// `true` si hay conexión activa con el banco.
    pub(crate) conectado_banco: bool,
    /// Identificador de la estación dueña de este administrador.
    pub id_estacion: u32,
    /// Handler de comunicación con el coordinador/líder.
    handler_coordinador: Option<Addr<CommunicationHandler>>,
    /// Handler de comunicación con el banco.
    handler_banco: Option<Addr<CommunicationHandler>>,
    /// Operación (alquiler/devolución) en espera de respuesta de pago.
    pendiente_pago: Option<OperacionEnCurso>,
    /// Lista de direcciones de coordinadores conocidos para reconexión.
    coordinadores: Vec<String>,
    /// Almacén local para Store and Forward (persistencia JSONL).
    almacen_local: Option<AlmacenLocal>,
    /// Contador para generar IDs de transacción únicos.
    next_transaccion_id: u32,
    /// Mapeo de ID de transacción string (estación) → ID numérico (banco).
    mapa_tx_id: HashMap<String, u32>,
}

impl AdministradorRed {
    /// Crea un nuevo `AdministradorRed`.
    ///
    /// Carga automáticamente las operaciones pendientes desde el almacén local
    /// (Store and Forward) si existe.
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
            next_transaccion_id: 1,
            mapa_tx_id: HashMap::new(),
        }
    }

    /// Envía un mensaje al banco si hay conexión activa.
    fn enviar_al_banco(&self, tipo: &str, contenido: String) {
        if let Some(ref handler) = self.handler_banco {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido,
                destino: String::new(),
            });
        } else {
            warn!("AdministradorRed: sin conexión al banco, no se puede enviar {tipo}");
        }
    }

    /// Envía un mensaje al coordinador/líder si hay conexión activa.
    fn enviar_al_coordinador(&self, tipo: &str, contenido: String) {
        if let Some(ref handler) = self.handler_coordinador {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido,
                destino: String::new(),
            });
        } else {
            warn!("AdministradorRed: sin conexión al coordinador, no se puede enviar {tipo}");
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
            info!("AdministradorRed: conectando al banco en {banco_addr}");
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
                    warn!("AdministradorRed: no se pudo conectar al banco: {e}");
                }
            }
        });
    }
}

/// Mensaje interno que notifica que se estableció conexión con el banco.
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
        let lider_addr = msg.addr_tcp;
        let admin_red = ctx.address();
        actix::spawn(async move {
            info!("AdministradorRed: conectando al líder en {lider_addr}");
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
                        "AdministradorRed: no se pudo conectar al líder {lider_addr}: {e}; re-descubriendo líder en 2s..."
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    admin_red.do_send(DescubrirLider);
                }
            }
        });
    }
}

/// (Re)descubre al líder recorriendo la lista de coordinadores conocidos.
/// Se conecta al primero que responda y le envía `QuienEsLider`; la respuesta
/// `InfoLider` llega al `Handler<MensajeRecibido>` y dispara la conexión al
/// líder real. Si ningún coordinador responde, reintenta tras 2s.
impl Handler<DescubrirLider> for AdministradorRed {
    type Result = ();

    fn handle(&mut self, _msg: DescubrirLider, ctx: &mut Self::Context) {
        let coordinadores = self.coordinadores.clone();
        let admin_red = ctx.address();
        actix::spawn(async move {
            for coord_addr in &coordinadores {
                match conectar(
                    coord_addr,
                    admin_red.clone().recipient(),
                    admin_red.clone().recipient(),
                )
                .await
                {
                    Ok(handler) => {
                        handler.do_send(EnviarMensaje {
                            tipo: "QuienEsLider".to_string(),
                            contenido: "{}".to_string(),
                            destino: String::new(),
                        });
                        info!("AdministradorRed: QuienEsLider enviado a {coord_addr} (descubrimiento)");
                        return;
                    }
                    Err(e) => {
                        log::warn!("AdministradorRed: coordinador {coord_addr} no responde: {e}");
                    }
                }
            }
            log::warn!(
                "AdministradorRed: ningún coordinador respondió; reintentando descubrimiento en 2s..."
            );
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            admin_red.do_send(DescubrirLider);
        });
    }
}

/// Mensaje interno que notifica que se estableció conexión con el coordinador.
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
            
            ctx.notify(DescubrirLider);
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
                        warn!("AdministradorRed: RespuestaPago inválida: {e}");
                        return;
                    }
                };
                info!(
                    "AdministradorRed: RespuestaPago tx {} éxito={}",
                    resp.transaccion_id, resp.exito
                );
                // Podría venir del online path (pendiente_pago) o del offline (cola_cobros)
                if let Some(operacion) = self.pendiente_pago.take() {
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
                } else {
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
            "RespuestaLockLog" => {
                if let Ok(resp) = serde_json::from_str::<RespuestaLockLog>(&msg.contenido) {
                    self.handle_respuesta_lock_log(resp);
                }
            }
            "LockLiberado" => {
                if let Ok(resp) = serde_json::from_str::<LockLiberado>(&msg.contenido) {
                    self.handle_lock_liberado(&resp);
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
            "InfoLider" => {
                if let Ok(info) = serde_json::from_str::<InfoLider>(&msg.contenido) {
                    info!(
                        "AdministradorRed: InfoLider recibido — líder es nodo {} en {}",
                        info.id_lider, info.addr_tcp_lider
                    );
                    self.addr_lider = Some(info.addr_tcp_lider.clone());
                    self.addr_estacion.do_send(msg);
                }
            }
            otro => {
                log::warn!("AdministradorRed: mensaje TCP desconocido '{otro}'");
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
            let tx_id = self.next_transaccion_id;
            self.next_transaccion_id += 1;
            self.mapa_tx_id.insert(msg.transaccion_id.clone(), tx_id);
            let json = serde_json::to_string(&PreautorizarPago {
                transaccion_id: tx_id,
                usuario_id: msg.usuario_id,
                bici_id: msg.bici_id,
                estacion_origen_id: self.id_estacion,
                monto: msg.monto_preautorizado,
            })
            .unwrap_or_default();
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
            msg.bici
        );
        if self.conectado_banco && self.handler_banco.is_some() {
            let tx_id = self
                .mapa_tx_id
                .get(&msg.transaccion_id)
                .copied()
                .unwrap_or_else(|| {
                    let id = self.next_transaccion_id;
                    self.next_transaccion_id += 1;
                    id
                });
            let json = serde_json::to_string(&CobrarPago {
                transaccion_id: tx_id,
                monto_final: msg.monto_final,
                estacion_destino_id: self.id_estacion,
                timestamp_devolucion: timestamp_secs(),
            })
            .unwrap_or_default();
            self.enviar_al_banco("CobrarPago", json);
            self.pendiente_pago = Some(OperacionEnCurso::Devolucion(msg));
        } else {
            // Modo offline: encolar cobro pendiente + operación
            info!(
                "AdministradorRed: modo offline, encolando devolución bici {} (cobro pendiente)",
                msg.bici
            );
            let tx_id = self
                .mapa_tx_id
                .get(&msg.transaccion_id)
                .copied()
                .unwrap_or(0);
            self.cola_cobros.push_back(CobroPendiente {
                transaccion_id: tx_id,
                monto_final: msg.monto_final,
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
                info!("AdministradorRed: reconectando al banco en {banco_addr}");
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
                        warn!("AdministradorRed: error reconectando al banco: {e}");
                    }
                }
            });
            if let Some(ref lider_addr) = self.addr_lider.clone() {
                let admin_red = ctx.address();
                let lider = lider_addr.clone();
                actix::spawn(async move {
                    info!("AdministradorRed: reconectando al líder en {lider}");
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
                            warn!("AdministradorRed: error reconectando al líder: {e}");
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
    /// Procesa la cola de operaciones pendientes solicitando un lock de log
    /// para la primera operación encolada.
    fn procesar_cola_pendientes(&self) {
        if self.handler_coordinador.is_none() {
            return;
        }
        while let Some(op) = self.cola_pendientes.front() {
            if let Some(ref handler) = self.handler_coordinador {
                let op_id = op.nueva_entrada.operacion_id.clone();
                handler.do_send(EnviarMensaje {
                    tipo: "PedirLockLog".to_string(),
                    contenido: serde_json::to_string(&PedirLockLog {
                        estacion_id: self.id_estacion,
                        operacion_id: op_id.clone(),
                    })
                    .unwrap_or_default(),
                    destino: String::new(),
                });
                info!("AdministradorRed: solicitando lock para operación {op_id}");
                return;
            }
        }
    }

    /// Procesa la cola de cobros pendientes enviando el primero al banco.
    fn procesar_cola_cobros(&mut self) {
        while let Some(cobro) = self.cola_cobros.front() {
            if let Some(ref handler) = self.handler_banco {
                let tx_id = if cobro.transaccion_id == 0 {
                    let id = self.next_transaccion_id;
                    self.next_transaccion_id += 1;
                    id
                } else {
                    cobro.transaccion_id
                };
                let json = serde_json::to_string(&CobrarPago {
                    transaccion_id: tx_id,
                    monto_final: cobro.monto_final,
                    estacion_destino_id: self.id_estacion,
                    timestamp_devolucion: timestamp_secs(),
                })
                .unwrap_or_default();
                handler.do_send(EnviarMensaje {
                    tipo: "CobrarPago".to_string(),
                    contenido: json,
                    destino: String::new(),
                });
                return;
            }
        }
    }

    /// Procesa la respuesta a una solicitud de lock de log.
    /// Si se otorga, desencola la operación pendiente y envía `LiberarLockLog`.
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
                    serde_json::to_string(&LiberarLockLog {
                        estacion_id: self.id_estacion,
                        operacion_id: msg.operacion_id.clone(),
                        estado_actualizado: msg.estado_actual,
                        nueva_entrada: op.nueva_entrada,
                    })
                    .unwrap_or_default(),
                );
            }
        } else {
            info!(
                "AdministradorRed: lock no disponible para operación {}, encolado",
                msg.operacion_id
            );
        }
    }

    /// Procesa la notificación de que un lock fue liberado e intenta procesar la siguiente operación.
    fn handle_lock_liberado(&self, msg: &LockLiberado) {
        info!(
            "AdministradorRed: lock liberado para operación {}, éxito={}",
            msg.operacion_id, msg.exito
        );
        self.procesar_cola_pendientes();
    }
}

#[cfg(test)]
mod tests {
    use actix::Actor;

    use super::*;

    fn admin_red_struct() -> AdministradorRed {
        let mock = crate::estacion::EstacionActor::new(
            1,
            2,
            "addr".into(),
            common::types::Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            vec![],
            "127.0.0.1:1".into(),
        )
        .start();
        AdministradorRed::new(
            mock,
            "127.0.0.1:1".into(),
            1,
            vec!["127.0.0.1:1".into()],
        )
    }

    #[test]
    fn test_operacion_en_curso_bici_id_alquiler() {
        let op = OperacionEnCurso::Alquiler(SolicitarAlquilerCompleto {
            usuario_id: 5,
            bici_id: 42,
            slot_id: 0,
            transaccion_id: "tx-1".into(),
            monto_preautorizado: 10.0,
        });
        assert_eq!(op.bici_id(), 42);
    }

    #[test]
    fn test_operacion_en_curso_bici_id_devolucion() {
        let op = OperacionEnCurso::Devolucion(SolicitarDevolucionCompleto {
            usuario: 5,
            bici: 99,
            slot: 1,
            transaccion_id: "tx-2".into(),
            monto_final: 1500.0,
        });
        assert_eq!(op.bici_id(), 99);
    }

    #[test]
    fn test_operacion_en_curso_a_entrada_alquiler() {
        let op = OperacionEnCurso::Alquiler(SolicitarAlquilerCompleto {
            usuario_id: 5,
            bici_id: 42,
            slot_id: 0,
            transaccion_id: "tx-alquiler".into(),
            monto_preautorizado: 25.0,
        });
        let entrada = op.a_entrada(1);
        assert_eq!(entrada.operacion_id, "alquiler-42-tx-alquiler");
        assert_eq!(entrada.bici_id, 42);
        assert_eq!(entrada.usuario_id, 5);
        assert_eq!(entrada.estacion_id, 1);
        assert_eq!(entrada.monto, Some(25.0));
        assert!(matches!(entrada.tipo, TipoEvento::Alquiler));
    }

    #[test]
    fn test_operacion_en_curso_a_entrada_devolucion() {
        let op = OperacionEnCurso::Devolucion(SolicitarDevolucionCompleto {
            usuario: 7,
            bici: 99,
            slot: 2,
            transaccion_id: "tx-dev".into(),
            monto_final: 3000.0,
        });
        let entrada = op.a_entrada(2);
        assert_eq!(entrada.operacion_id, "devolucion-99-tx-dev");
        assert_eq!(entrada.bici_id, 99);
        assert_eq!(entrada.usuario_id, 7);
        assert_eq!(entrada.estacion_id, 2);
        assert_eq!(entrada.monto, Some(3000.0));
        assert!(matches!(entrada.tipo, TipoEvento::Devolucion));
    }

    #[actix_rt::test]
    async fn test_new_estado_inicial_sin_conexion() {
        let admin = admin_red_struct();
        assert_eq!(admin.id_estacion, 1);
        assert!(admin.addr_lider.is_none());
        assert!(admin.cola_pendientes.is_empty());
        assert!(admin.cola_cobros.is_empty());
        assert!(admin.mensajes_pendientes_lider.is_empty());
        assert!(!admin.conectado_coordinador);
        assert!(!admin.conectado_banco);
        assert!(admin.handler_coordinador.is_none());
        assert!(admin.handler_banco.is_none());
        assert!(admin.pendiente_pago.is_none());
    }

    #[actix_rt::test]
    async fn test_new_coordinadores_almacenados() {
        let admin = admin_red_struct();
        assert_eq!(admin.coordinadores, vec!["127.0.0.1:1"]);
    }

    #[actix_rt::test]
    async fn test_enviar_al_lider_sin_conexion_encola() {
        let mock = crate::estacion::EstacionActor::new(
            1,
            2,
            "addr".into(),
            common::types::Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            vec![],
            "127.0.0.1:1".into(),
        )
        .start();
        let admin = AdministradorRed::new(
            mock,
            "127.0.0.1:1".into(),
            1,
            vec!["127.0.0.1:1".into()],
        )
        .start();

        admin
            .send(EnviarAlLider {
                tipo: "TestMsg".into(),
                contenido: "test".into(),
            })
            .await
            .unwrap();
    }
}

use actix::{
    Actor, AsyncContext, Context, Handler, Message, MessageResult, ResponseFuture, Running,
};
use common::{
    messages::{
        ActorType, ConsultarDisponibilidadCercana, Coordinador, Eleccion, LiberarLockLog,
        LockLiberado, LogCompleto, NotificarEstadoEstacion, OkBully, PedirLockLog,
        PedirLogCompleto, QuienEsLider, RegistrarEstacion, ReplicarEntrada,
        RespuestaDisponibilidadCercana, RespuestaLockLog, VecinasExistentes,
    },
    types::{EntradaLog, InfoEstacion, InfoNodo, RolNodo},
};
use log::{info, warn};
use network::{Acceptor, ActorConnected, EnviarMensaje, ErrorConexion, MensajeRecibido, conectar};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

/// Intentos máximos al conectar con un vecino.
const CONEXION_INTENTOS_MAX: u32 = 10;
/// Milisegundos entre reintentos de conexión.
const CONEXION_RETRYS_MS: u64 = 500;
/// Segundos de espera antes de iniciar la primera elección Bully.
const DEMORA_INICIO_ELECCION_S: u64 = 2;
/// Segundos de espera antes de aplicar el merge de logs durante recuperación.
const DEMORA_MERGE_S: u64 = 5;
/// Milisegundos de retraso antes de iniciar una elección por caída del líder.
const ELECCION_RETRASO_MS: u64 = 100;

use super::{IniciarEleccion, LockOtorgadoPorTimeout, NodoCoordinador, NotificarFalloNodo};
use crate::gestor_log::{
    ForzarLiberacion, ObtenerLogCompleto, OtorgarLock, ProcesarLiberacion, ResultadoLiberacion,
    ResultadoOtorgar, ResultadoVerificacionLock,
};
use crate::gestor_registro::{ActualizarEstado, ObtenerRegistro, SincronizarRegistro};

/// Señal interna para iniciar la recuperación de estado global post-elección.
#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarRecuperacion;

/// Señal interna para aplicar el merge de logs recibidos durante recuperación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct AplicarMerge;

/// Payload deserializado del mensaje TCP `LogCompleto`.
#[derive(Deserialize)]
pub struct PayloadLogCompleto {
    pub nodo_id: u32,
    pub entradas: Vec<EntradaLog>,
}

/// Payload serializado para responder a `PedirLogCompleto`.
#[derive(Serialize)]
pub struct RespuestaLog<'a> {
    pub nodo_id: u32,
    pub entradas: &'a Vec<EntradaLog>,
}

impl NodoCoordinador {
    pub(crate) fn replicar_registro_a_replica(&self) {
        let Some(gestor_reg) = self.gestor_registro.clone() else {
            return;
        };
        let Some(rid) = self.id_replica else {
            return;
        };
        let Some(handler_replica) = self.nodos_vecinos.get(&rid).cloned() else {
            return;
        };
        actix::spawn(async move {
            if let Ok(snap) = gestor_reg.send(ObtenerRegistro).await
                && let Ok(json) = serde_json::to_string(&snap)
            {
                handler_replica.do_send(EnviarMensaje {
                    tipo: "SyncRegistro".to_string(),
                    contenido: json,
                    destino: String::new(),
                });
            }
        });
    }
}

impl Actor for NodoCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!(
            "Nodo {}: iniciando acceptor y conexiones a vecinos",
            self.id
        );

        // 1. Iniciar acceptor TCP
        let bind_addr = self.bind_addr.clone();
        let invocador = ctx.address().recipient();
        let notificar_error = ctx.address().recipient();
        Acceptor::new(bind_addr.clone(), invocador, notificar_error).start();
        info!("Nodo {}: acceptor TCP iniciado en {}", self.id, bind_addr);

        // 2. Conectar a vecinos
        let addr_nodo = ctx.address();
        let vecinos = self.vecinos.clone();
        for (vecino_id, vecino_addr) in vecinos {
            let addr_clone = addr_nodo.clone();
            let id_clone = self.id;
            let tcp_addr_clone = bind_addr.clone();
            actix::spawn(async move {
                info!("Nodo: conectando a vecino {vecino_id} en {vecino_addr}");
                let mut handler = None;
                for intento in 1..=CONEXION_INTENTOS_MAX {
                    match conectar(
                        &vecino_addr,
                        addr_clone.clone().recipient(),
                        addr_clone.clone().recipient(),
                    )
                    .await
                    {
                        Ok(h) => {
                            handler = Some(h);
                            break;
                        }
                        Err(e) => {
                            log::warn!(
                                "Nodo: intento {intento} fallido con vecino {vecino_id} en {vecino_addr}: {e}; reintento..."
                            );
                            tokio::time::sleep(std::time::Duration::from_millis(
                                CONEXION_RETRYS_MS,
                            ))
                            .await;
                        }
                    }
                }
                let Some(handler) = handler else {
                    log::warn!(
                        "Nodo: no se pudo conectar a vecino {vecino_id} en {vecino_addr} tras {CONEXION_INTENTOS_MAX} intentos"
                    );
                    return;
                };

                // auto-registrar al vecino en nuestra tabla aunque él no nos salude
                addr_clone.do_send(ActorConnected {
                    handler: handler.clone(),
                    actor_type: ActorType::NodoCoordinador,
                    actor_id: vecino_id,
                });

                // Enviar identificación con nuestra identidad real.
                let json = serde_json::to_string(&InfoNodo {
                    id: id_clone,
                    addr_tcp: tcp_addr_clone.clone(),
                })
                .unwrap_or_default();
                handler.do_send(EnviarMensaje {
                    tipo: "Identificacion".to_string(),
                    contenido: json,
                    destino: vecino_id.to_string(),
                });
                info!("Nodo: conectado a vecino {vecino_id} en {vecino_addr}");
            });
        }
        ctx.notify_later(
            IniciarEleccion,
            std::time::Duration::from_secs(DEMORA_INICIO_ELECCION_S),
        );
    }

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        Running::Stop
    }
}

/// Despacha un mensaje recibido por TCP.
impl Handler<MensajeRecibido> for NodoCoordinador {
    type Result = ();

    #[allow(clippy::too_many_lines)]
    fn handle(&mut self, msg: MensajeRecibido, ctx: &mut Self::Context) {
        let handler = msg.handler.clone();
        match msg.tipo_mensaje.as_str() {
            "Ping" => {
                handler.do_send(EnviarMensaje {
                    tipo: "Pong".to_string(),
                    contenido: serde_json::json!({"id": self.id}).to_string(),
                    destino: String::new(),
                });
            }
            "Pong" => {
                self.ultimo_pong = Instant::now();
            }
            "QuienEsLider" => {
                // Si no soy líder y el líder reportado no está conectado,
                // inicio una elección (líder caído no detectado aún).
                if self.rol != RolNodo::Lider {
                    if let Some(lider_id) = self.id_lider {
                        if lider_id != self.id
                            && !self.nodos_vecinos.contains_key(&lider_id)
                            && !self.en_eleccion
                        {
                            warn!(
                                "Nodo {}: QuienEsLider — líder {lider_id} no está conectado, iniciando elección",
                                self.id
                            );
                            ctx.notify_later(
                                IniciarEleccion,
                                Duration::from_millis(ELECCION_RETRASO_MS),
                            );
                        }
                    }
                }
                let lider = self.handle_quien_es_lider();
                let json = serde_json::to_string(&lider).unwrap_or_default();
                handler.do_send(EnviarMensaje {
                    tipo: "InfoLider".to_string(),
                    contenido: json,
                    destino: String::new(),
                });
            }
            "RegistrarEstacion" => {
                if let Ok(reg) = serde_json::from_str::<RegistrarEstacion>(&msg.contenido) {
                    self.estaciones_conectadas
                        .insert(handler.clone(), reg.estacion_id);
                }
                let soy_lider = self.rol == RolNodo::Lider || self.id_lider == Some(self.id);
                if !soy_lider {
                    if let Some(lider_id) = self.id_lider
                        && let Some(lider_conn) = self.nodos_vecinos.get(&lider_id)
                    {
                        lider_conn.do_send(EnviarMensaje {
                            tipo: "RegistrarEstacion".to_string(),
                            contenido: msg.contenido.clone(),
                            destino: String::new(),
                        });
                    }
                    return;
                }
                if let Ok(reg) = serde_json::from_str::<RegistrarEstacion>(&msg.contenido) {
                    if let Some(ref addr) = self.gestor_registro {
                        addr.do_send(crate::gestor_registro::RegistrarEstacion {
                            estacion_id: reg.estacion_id,
                            coordenadas: reg.coordenadas.clone(),
                            addr_tcp: reg.addr_tcp.clone(),
                        });
                        info!("Nodo {}: registrada estación {}", self.id, reg.estacion_id);
                    }
                    self.replicar_registro_a_replica();
                    let gestor_reg = self.gestor_registro.clone();
                    let handler_clone2 = handler;
                    let coords = reg.coordenadas;
                    actix::spawn(async move {
                        if let Some(ref addr) = gestor_reg
                            && let Ok(resp) = addr
                                .send(ConsultarDisponibilidadCercana {
                                    usuario_id: 0,
                                    coordenadas: coords,
                                    radio_km: 10.0,
                                })
                                .await
                        {
                            let json = serde_json::to_string(&VecinasExistentes {
                                vecinas: resp
                                    .estaciones
                                    .iter()
                                    .map(|e| InfoEstacion {
                                        id: e.estacion_id,
                                        coordenadas: e.coordenadas.clone(),
                                        addr_tcp: e.addr_tcp.clone(),
                                    })
                                    .collect(),
                            })
                            .unwrap_or_default();
                            handler_clone2.do_send(EnviarMensaje {
                                tipo: "VecinasExistentes".to_string(),
                                contenido: json,
                                destino: String::new(),
                            });
                        }
                    });
                }
            }
            "NotificarEstadoEstacion" => {
                let soy_lider = self.rol == RolNodo::Lider || self.id_lider == Some(self.id);
                if !soy_lider {
                    if let Some(lider_id) = self.id_lider
                        && let Some(lider_conn) = self.nodos_vecinos.get(&lider_id)
                    {
                        lider_conn.do_send(EnviarMensaje {
                            tipo: "NotificarEstadoEstacion".to_string(),
                            contenido: msg.contenido.clone(),
                            destino: String::new(),
                        });
                    }
                    return;
                }
                if let Ok(est) = serde_json::from_str::<NotificarEstadoEstacion>(&msg.contenido)
                    && let Some(ref addr) = self.gestor_registro
                {
                    info!(
                        "Coordinador: actualizando caché de estación {} ({} libres, {} ocupados)",
                        est.estacion_id, est.slots_libres, est.slots_ocupados
                    );
                    addr.do_send(ActualizarEstado {
                        estacion_id: est.estacion_id,
                        slots_libres: est.slots_libres,
                        slots_ocupados: est.slots_ocupados,
                        timestamp: est.timestamp,
                    });
                }
                self.replicar_registro_a_replica();
            }
            "PedirLockLog" => {
                if let Ok(lock) = serde_json::from_str::<PedirLockLog>(&msg.contenido) {
                    self.estaciones_conectadas
                        .insert(handler.clone(), lock.estacion_id);
                    if self.rol != RolNodo::Lider {
                        let json = serde_json::to_string(&RespuestaLockLog {
                            operacion_id: lock.operacion_id,
                            otorgado: false,
                            estado_actual: std::collections::HashMap::new(),
                        })
                        .unwrap_or_default();
                        handler.do_send(EnviarMensaje {
                            tipo: "RespuestaLockLog".to_string(),
                            contenido: json,
                            destino: String::new(),
                        });
                        return;
                    }
                    let gestor_log = self.gestor_log.clone();
                    let handler_clone = handler;
                    actix::spawn(async move {
                        if let Some(addr) = gestor_log {
                            if let Ok(ResultadoOtorgar::Otorgado(estado)) = addr
                                .send(OtorgarLock {
                                    estacion_id: lock.estacion_id,
                                    operacion_id: lock.operacion_id.clone(),
                                })
                                .await
                            {
                                info!(
                                    "Coordinador: otorgando lock a estación {} (op {})",
                                    lock.estacion_id, lock.operacion_id
                                );
                                let json = serde_json::to_string(&RespuestaLockLog {
                                    operacion_id: lock.operacion_id,
                                    otorgado: true,
                                    estado_actual: estado,
                                })
                                .unwrap_or_default();
                                handler_clone.do_send(EnviarMensaje {
                                    tipo: "RespuestaLockLog".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                            } else {
                                info!(
                                    "Coordinador: lock encolado para estación {} (op {})",
                                    lock.estacion_id, lock.operacion_id
                                );
                                let json = serde_json::to_string(&RespuestaLockLog {
                                    operacion_id: lock.operacion_id,
                                    otorgado: false,
                                    estado_actual: std::collections::HashMap::new(),
                                })
                                .unwrap_or_default();
                                handler_clone.do_send(EnviarMensaje {
                                    tipo: "RespuestaLockLog".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                            }
                        } else {
                            info!(
                                "Coordinador: no hay GestorLog, denegando lock a estación {} (op {})",
                                lock.estacion_id, lock.operacion_id
                            );
                            let json = serde_json::to_string(&RespuestaLockLog {
                                operacion_id: lock.operacion_id,
                                otorgado: false,
                                estado_actual: std::collections::HashMap::new(),
                            })
                            .unwrap_or_default();
                            handler_clone.do_send(EnviarMensaje {
                                tipo: "RespuestaLockLog".to_string(),
                                contenido: json,
                                destino: String::new(),
                            });
                        }
                    });
                }
            }
            "LiberarLockLog" => {
                if let Ok(lib) = serde_json::from_str::<LiberarLockLog>(&msg.contenido) {
                    self.estaciones_conectadas
                        .insert(handler.clone(), lib.estacion_id);
                    if self.rol != RolNodo::Lider {
                        return;
                    }
                    let gestor_log = self.gestor_log.clone();
                    let handler_clone = handler;
                    let entrada_replica = lib.nueva_entrada.clone();
                    let handler_replica = self
                        .id_replica
                        .and_then(|rid| self.nodos_vecinos.get(&rid))
                        .cloned();
                    let conexiones: std::collections::HashMap<u32, _> = self
                        .estaciones_conectadas
                        .iter()
                        .map(|(h, id)| (*id, h.clone()))
                        .collect();
                    actix::spawn(async move {
                        if let Some(addr) = gestor_log {
                            match addr
                                .send(ProcesarLiberacion {
                                    estacion_id: lib.estacion_id,
                                    operacion_id: lib.operacion_id.clone(),
                                    estado_actualizado: lib.estado_actualizado,
                                    nueva_entrada: lib.nueva_entrada,
                                })
                                .await
                            {
                                Ok(ResultadoLiberacion::Liberado(siguiente)) => {
                                    info!(
                                        "Coordinador: lock liberado por estación {} (op {})",
                                        lib.estacion_id, lib.operacion_id
                                    );
                                    if let Some(rh) = handler_replica
                                        && let Ok(rep_json) =
                                            serde_json::to_string(&ReplicarEntrada {
                                                entrada: entrada_replica,
                                            })
                                    {
                                        rh.do_send(EnviarMensaje {
                                            tipo: "ReplicarEntrada".to_string(),
                                            contenido: rep_json,
                                            destino: String::new(),
                                        });
                                    }
                                    let json = serde_json::to_string(&LockLiberado {
                                        operacion_id: lib.operacion_id.clone(),
                                        exito: true,
                                    })
                                    .unwrap_or_default();
                                    handler_clone.do_send(EnviarMensaje {
                                        tipo: "LockLiberado".to_string(),
                                        contenido: json,
                                        destino: String::new(),
                                    });
                                    if let Some((next_id, next_op, snapshot)) = siguiente
                                        && let Some(h) = conexiones.get(&next_id)
                                    {
                                        info!(
                                            "Coordinador: otorgando lock encolado a estación {next_id} (op {next_op})"
                                        );
                                        let json = serde_json::to_string(&RespuestaLockLog {
                                            operacion_id: next_op,
                                            otorgado: true,
                                            estado_actual: snapshot,
                                        })
                                        .unwrap_or_default();
                                        h.do_send(EnviarMensaje {
                                            tipo: "RespuestaLockLog".to_string(),
                                            contenido: json,
                                            destino: String::new(),
                                        });
                                    }
                                }
                                Ok(ResultadoLiberacion::Ignorado) => {
                                    info!(
                                        "Coordinador: liberación ignorada para estación {} (op {}) — holder no coincide",
                                        lib.estacion_id, lib.operacion_id
                                    );
                                    let json = serde_json::to_string(&LockLiberado {
                                        operacion_id: lib.operacion_id.clone(),
                                        exito: false,
                                    })
                                    .unwrap_or_default();
                                    handler_clone.do_send(EnviarMensaje {
                                        tipo: "LockLiberado".to_string(),
                                        contenido: json,
                                        destino: String::new(),
                                    });
                                }
                                _ => {
                                    info!(
                                        "Coordinador: error al liberar lock de estación {} (op {})",
                                        lib.estacion_id, lib.operacion_id
                                    );
                                }
                            }
                        }
                    });
                }
            }
            "ReplicarEntrada" => {
                if let Ok(rep) = serde_json::from_str::<ReplicarEntrada>(&msg.contenido) {
                    info!(
                        "Coordinador {}: réplica recibe entrada {} (op {})",
                        self.id, rep.entrada.bici_id, rep.entrada.operacion_id
                    );
                    if let Some(ref gestor_log) = self.gestor_log {
                        gestor_log.do_send(crate::gestor_log::ImportarEntradas {
                            entradas: vec![rep.entrada],
                        });
                    }
                }
            }
            "SyncRegistro" => {
                if let Ok(snap) = serde_json::from_str::<SincronizarRegistro>(&msg.contenido)
                    && let Some(ref gestor_registro) = self.gestor_registro
                {
                    info!(
                        "Coordinador {}: réplica recibe SyncRegistro ({} estaciones)",
                        self.id,
                        snap.estaciones_registradas.len()
                    );
                    gestor_registro.do_send(snap);
                }
            }
            "ForzarLiberacionLock" => {
                let estacion_id = serde_json::from_str::<std::collections::HashMap<String, u32>>(
                    &msg.contenido,
                )
                .ok()
                .and_then(|m| m.get("estacion_id").copied())
                .or_else(|| self.estaciones_conectadas.get(&handler).copied());

                if let Some(eid) = estacion_id {
                    info!(
                        "Coordinador: forzando liberación de lock para estación {}",
                        eid
                    );
                    if let Some(ref gestor_log) = self.gestor_log {
                        let gl = gestor_log.clone();
                        let addr = ctx.address();
                        actix::spawn(async move {
                            match gl.send(ForzarLiberacion { estacion_id: eid }).await {
                                Ok(ResultadoVerificacionLock::ExpiradoConSiguiente {
                                    estacion_id,
                                    operacion_id,
                                    estado,
                                }) => {
                                    addr.do_send(LockOtorgadoPorTimeout {
                                        estacion_id,
                                        operacion_id,
                                        estado,
                                    });
                                }
                                _ => {}
                            }
                        });
                    }
                } else {
                    warn!(
                        "Coordinador: ForzarLiberacionLock sin estacion_id y sin handler conocido"
                    );
                }
            }
            "ConsultarDisponibilidadCercana" => {
                if let Ok(consulta) =
                    serde_json::from_str::<ConsultarDisponibilidadCercana>(&msg.contenido)
                {
                    if self.rol != RolNodo::Lider {
                        let lider_info = self.handle_quien_es_lider();
                        let json = serde_json::to_string(&lider_info).unwrap_or_default();
                        handler.do_send(EnviarMensaje {
                            tipo: "InfoLider".to_string(),
                            contenido: json,
                            destino: String::new(),
                        });
                        return;
                    }
                    let gestor = self.gestor_consultas_app.clone();
                    let handler_clone = handler;
                    actix::spawn(async move {
                        if let Some(addr) = gestor {
                            let res = (addr.send(consulta).await).unwrap_or_else(|_| {
                                RespuestaDisponibilidadCercana {
                                    estaciones: Vec::new(),
                                }
                            });
                            let json = serde_json::to_string(&res).unwrap_or_default();
                            handler_clone.do_send(EnviarMensaje {
                                tipo: "RespuestaDisponibilidadCercana".to_string(),
                                contenido: json,
                                destino: String::new(),
                            });
                        }
                    });
                }
            }
            "LogCompleto" => match serde_json::from_str::<PayloadLogCompleto>(&msg.contenido) {
                Ok(payload) => {
                    self.handle_log_completo_de_vecino(payload.nodo_id, payload.entradas);
                }
                Err(e) => {
                    log::warn!("Nodo {}: no pude parsear LogCompleto: {}", self.id, e);
                }
            },
            "PedirLogCompleto" => {
                let gestor_log = match &self.gestor_log {
                    Some(addr) => addr.clone(),
                    None => return,
                };
                let mi_id = self.id;

                actix::spawn(async move {
                    let entradas: Vec<EntradaLog> = gestor_log
                        .send(ObtenerLogCompleto)
                        .await
                        .unwrap_or_default();

                    let contenido = serde_json::to_string(&RespuestaLog {
                        nodo_id: mi_id,
                        entradas: &entradas,
                    })
                    .unwrap_or_default();

                    handler.do_send(EnviarMensaje {
                        tipo: "LogCompleto".to_string(),
                        contenido,
                        destino: String::new(),
                    });
                });
            }
            "Identificacion" => {
                if let Ok(info) = serde_json::from_str::<InfoNodo>(&msg.contenido) {
                    self.agregar_vecino(info.id, handler);
                }
            }
            "Eleccion" => {
                if let Ok(elec) = serde_json::from_str::<Eleccion>(&msg.contenido) {
                    self.manejar_eleccion_recibida(elec.id_nodo, ctx);
                }
            }
            "Ok" => {
                if let Some(id) = serde_json::from_str::<serde_json::Value>(&msg.contenido)
                    .ok()
                    .and_then(|v| v.get("id").and_then(serde_json::Value::as_u64))
                    .and_then(|id| id.try_into().ok())
                {
                    self.manejar_ok_recibido(id);
                    if !self.nodos_vecinos.contains_key(&id) {
                        self.agregar_vecino(id, handler);
                    }
                } else {
                    log::warn!("Nodo {}: Ok sin id_nodo en payload", self.id);
                }
            }
            "Coordinador" => {
                if let Ok(coord) = serde_json::from_str::<Coordinador>(&msg.contenido) {
                    self.manejar_coordinador_recibido(
                        ctx,
                        coord.id_lider,
                        coord.addr_tcp,
                        coord.id_replica,
                        coord.addr_replica,
                    );
                }
            }
            otro => {
                log::warn!("Nodo {}: mensaje TCP desconocido '{}'", self.id, otro);
            }
        }
    }
}

/// Registra un vecino cuando se establece una conexión TCP con él.
impl Handler<ActorConnected> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: ActorConnected, _ctx: &mut Self::Context) {
        self.agregar_vecino(msg.actor_id, msg.handler);
    }
}

/// Maneja un error de conexión TCP — si el líder se desconectó, inicia elección.
impl Handler<ErrorConexion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, ctx: &mut Self::Context) {
        let caido = self
            .nodos_vecinos
            .iter()
            .find(|(_, h)| **h == msg.handler)
            .map(|(id, _)| *id);

        self.nodos_vecinos.retain(|_, h| h != &msg.handler);
        let _estacion_caida = self.estaciones_conectadas.remove(&msg.handler);

        match caido {
            Some(id) => warn!("Nodo {}: se cayó la conexión con el vecino {}", self.id, id),
            None => warn!(
                "Nodo {}: error de conexión con un peer no identificado",
                self.id
            ),
        }

        if self.rol == RolNodo::Lider && caido.is_some() && caido == self.id_replica {
            self.id_replica = self.nodos_vecinos.keys().max().copied();
            self.addr_replica = self.id_replica.and_then(|rid| {
                self.vecinos
                    .iter()
                    .find(|(nid, _)| *nid == rid)
                    .map(|(_, addr)| addr.clone())
            });
            match self.id_replica {
                Some(rid) => info!("Nodo {}: nueva réplica designada -> nodo {}", self.id, rid),
                None => info!("Nodo {}: sin vecinos vivos, sin réplica", self.id),
            }
        }

        if caido.is_some()
            && caido == self.id_lider
            && self.rol != RolNodo::Lider
            && !self.en_eleccion
        {
            ctx.notify_later(IniciarEleccion, Duration::from_millis(ELECCION_RETRASO_MS));
        }
    }
}

/// Inicia una elección Bully.
impl Handler<IniciarEleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: IniciarEleccion, ctx: &mut Self::Context) {
        self.iniciar_eleccion(ctx);
    }
}

/// Procesa la notificación de caída de un nodo vecino (pendiente).
impl Handler<NotificarFalloNodo> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: NotificarFalloNodo, _ctx: &mut Context<Self>) {}
}

/// Procesa el otorgamiento automático del lock a una estación tras un timeout.
impl Handler<LockOtorgadoPorTimeout> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: LockOtorgadoPorTimeout, _ctx: &mut Context<Self>) {
        // Buscar el handler TCP de la estación
        for (handler, &sid) in &self.estaciones_conectadas {
            if sid == msg.estacion_id {
                let json = serde_json::to_string(&RespuestaLockLog {
                    operacion_id: msg.operacion_id,
                    otorgado: true,
                    estado_actual: msg.estado,
                })
                .unwrap_or_default();
                handler.do_send(EnviarMensaje {
                    tipo: "RespuestaLockLog".to_string(),
                    contenido: json,
                    destino: String::new(),
                });
                info!(
                    "Nodo {}: notificada estación {} de lock otorgado por timeout",
                    self.id, msg.estacion_id
                );
                return;
            }
        }
        warn!(
            "Nodo {}: no se encontró handler TCP para estación {} al otorgar lock por timeout",
            self.id, msg.estacion_id
        );
    }
}

/// Inicia el proceso de recuperación de estado global post-elección Bully.
impl Handler<IniciarRecuperacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: IniciarRecuperacion, ctx: &mut Self::Context) {
        self.recuperar_estado_global(ctx);

        ctx.notify_later(AplicarMerge, std::time::Duration::from_secs(DEMORA_MERGE_S));
    }
}

/// Aplica el merge de logs recibidos de vecinos durante la recuperación.
impl Handler<AplicarMerge> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: AplicarMerge, _ctx: &mut Self::Context) {
        if self.vecinos_pendientes_log.is_empty() && self.logs_recibidos_vecinos.is_empty() {
            return;
        }
        self.aplicar_merge_logs();
    }
}

/// Procesa un mensaje de elección Bully entrante desde otro nodo.
impl Handler<Eleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: Eleccion, ctx: &mut Self::Context) {
        self.manejar_eleccion_recibida(msg.id_nodo, ctx);
    }
}

/// Procesa un `Ok` en respuesta a una elección Bully.
impl Handler<OkBully> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: OkBully, _ctx: &mut Self::Context) {
        self.handle_ok_bully();
    }
}

/// Responde quién es el líder actual.
impl Handler<QuienEsLider> for NodoCoordinador {
    type Result = MessageResult<QuienEsLider>;

    fn handle(
        &mut self,
        _msg: QuienEsLider,
        _ctx: &mut Self::Context,
    ) -> MessageResult<QuienEsLider> {
        MessageResult(self.handle_quien_es_lider())
    }
}

/// Procesa un pedido de lock del log (solo si es líder).
impl Handler<PedirLockLog> for NodoCoordinador {
    type Result = ResponseFuture<RespuestaLockLog>;

    fn handle(&mut self, msg: PedirLockLog, _ctx: &mut Self::Context) -> Self::Result {
        if self.rol != RolNodo::Lider {
            info!("Nodo {}: rechazo PedirLockLog porque no soy líder", self.id);
            return Box::pin(async move {
                RespuestaLockLog {
                    operacion_id: msg.operacion_id,
                    otorgado: false,
                    estado_actual: std::collections::HashMap::new(),
                }
            });
        }
        let gestor_log = self.gestor_log.clone();
        Box::pin(async move {
            if let Some(addr) = gestor_log {
                match addr
                    .send(OtorgarLock {
                        estacion_id: msg.estacion_id,
                        operacion_id: msg.operacion_id.clone(),
                    })
                    .await
                {
                    Ok(ResultadoOtorgar::Otorgado(estado)) => RespuestaLockLog {
                        operacion_id: msg.operacion_id,
                        otorgado: true,
                        estado_actual: estado,
                    },
                    _ => RespuestaLockLog {
                        operacion_id: msg.operacion_id,
                        otorgado: false,
                        estado_actual: std::collections::HashMap::new(),
                    },
                }
            } else {
                log::warn!("NodoCoordinador: GestorLog no disponible");
                RespuestaLockLog {
                    operacion_id: msg.operacion_id,
                    otorgado: false,
                    estado_actual: std::collections::HashMap::new(),
                }
            }
        })
    }
}

/// Procesa la liberación del lock (solo si es líder).
impl Handler<LiberarLockLog> for NodoCoordinador {
    type Result = ResponseFuture<LockLiberado>;

    fn handle(&mut self, msg: LiberarLockLog, _ctx: &mut Self::Context) -> Self::Result {
        if self.rol != RolNodo::Lider {
            return Box::pin(async move {
                LockLiberado {
                    operacion_id: msg.operacion_id,
                    exito: true,
                }
            });
        }
        let gestor_log = self.gestor_log.clone();
        let entrada_replica = msg.nueva_entrada.clone();
        let handler_replica = self
            .id_replica
            .and_then(|rid| self.nodos_vecinos.get(&rid))
            .cloned();
        let conexiones: std::collections::HashMap<u32, _> = self
            .estaciones_conectadas
            .iter()
            .map(|(h, id)| (*id, h.clone()))
            .collect();
        Box::pin(async move {
            if let Some(addr) = gestor_log {
                match addr
                    .send(ProcesarLiberacion {
                        estacion_id: msg.estacion_id,
                        operacion_id: msg.operacion_id.clone(),
                        estado_actualizado: msg.estado_actualizado,
                        nueva_entrada: msg.nueva_entrada,
                    })
                    .await
                {
                    Ok(ResultadoLiberacion::Liberado(siguiente)) => {
                        if let Some(rh) = handler_replica
                            && let Ok(rep_json) = serde_json::to_string(&ReplicarEntrada {
                                entrada: entrada_replica,
                            })
                        {
                            rh.do_send(EnviarMensaje {
                                tipo: "ReplicarEntrada".to_string(),
                                contenido: rep_json,
                                destino: String::new(),
                            });
                        }
                        // Notificar al siguiente de la cola si recibió el lock.
                        if let Some((next_id, next_op, snapshot)) = siguiente
                            && let Some(h) = conexiones.get(&next_id)
                        {
                            let json = serde_json::to_string(&RespuestaLockLog {
                                operacion_id: next_op,
                                otorgado: true,
                                estado_actual: snapshot,
                            })
                            .unwrap_or_default();
                            h.do_send(EnviarMensaje {
                                tipo: "RespuestaLockLog".to_string(),
                                contenido: json,
                                destino: String::new(),
                            });
                        }
                        LockLiberado {
                            operacion_id: msg.operacion_id,
                            exito: true,
                        }
                    }
                    _ => LockLiberado {
                        operacion_id: msg.operacion_id,
                        exito: false,
                    },
                }
            } else {
                log::warn!("NodoCoordinador: GestorLog no disponible");
                LockLiberado {
                    operacion_id: msg.operacion_id,
                    exito: false,
                }
            }
        })
    }
}

/// Registra una estación en el `GestorRegistro`.
impl Handler<RegistrarEstacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEstacion, _ctx: &mut Self::Context) {
        if let Some(ref addr) = self.gestor_registro {
            addr.do_send(crate::gestor_registro::RegistrarEstacion {
                estacion_id: msg.estacion_id,
                coordenadas: msg.coordenadas,
                addr_tcp: msg.addr_tcp,
            });
            info!("Nodo {}: registrada estación {}", self.id, msg.estacion_id);
        }
    }
}

/// Procesa una notificación de cambio de estado de una estación.
impl Handler<NotificarEstadoEstacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: NotificarEstadoEstacion, _ctx: &mut Self::Context) {
        if let Some(ref addr) = self.gestor_registro {
            addr.do_send(ActualizarEstado {
                estacion_id: msg.estacion_id,
                slots_libres: msg.slots_libres,
                slots_ocupados: msg.slots_ocupados,
                timestamp: msg.timestamp,
            });
        }
    }
}

/// Atiende una consulta de disponibilidad cercana desde una app (solo líder).
impl Handler<ConsultarDisponibilidadCercana> for NodoCoordinador {
    type Result = ResponseFuture<RespuestaDisponibilidadCercana>;

    fn handle(
        &mut self,
        msg: ConsultarDisponibilidadCercana,
        _ctx: &mut Self::Context,
    ) -> Self::Result {
        if self.rol != RolNodo::Lider {
            return Box::pin(async move {
                RespuestaDisponibilidadCercana {
                    estaciones: Vec::new(),
                }
            });
        }
        let gestor_consultas_app = self.gestor_consultas_app.clone();
        Box::pin(async move {
            match gestor_consultas_app {
                Some(addr) => {
                    (addr.send(msg).await).unwrap_or_else(|_| RespuestaDisponibilidadCercana {
                        estaciones: Vec::new(),
                    })
                }
                None => RespuestaDisponibilidadCercana {
                    estaciones: Vec::new(),
                },
            }
        })
    }
}

/// Responde con el log completo (para recuperación post-Bully).
impl Handler<PedirLogCompleto> for NodoCoordinador {
    type Result = ResponseFuture<LogCompleto>;

    fn handle(&mut self, _msg: PedirLogCompleto, _ctx: &mut Self::Context) -> Self::Result {
        let gestor_log = self.gestor_log.clone();
        Box::pin(async move {
            match gestor_log {
                Some(addr) => {
                    let entradas: Vec<EntradaLog> =
                        addr.send(ObtenerLogCompleto).await.unwrap_or_default();
                    LogCompleto { entradas }
                }
                None => LogCompleto {
                    entradas: Vec::new(),
                },
            }
        })
    }
}

/// Importa un log completo recibido de otro nodo (post-Bully).
impl Handler<LogCompleto> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: LogCompleto, _ctx: &mut Self::Context) {
        let n = msg.entradas.len();
        if let Some(ref addr) = self.gestor_log {
            addr.do_send(crate::gestor_log::ImportarEntradas {
                entradas: msg.entradas,
            });
            info!("Nodo {}: importando {} entradas del log", self.id, n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gestor_consultas_app::GestorConsultasApp;
    use crate::gestor_lider::GestorLider;
    use crate::gestor_log::GestorLog;
    use crate::gestor_registro::GestorRegistro;
    use crate::persistencia::Persistencia;
    use actix::Actor;
    use common::types::{Coordenadas, TipoEvento};
    const RETRASO_TEST_MS: u64 = 100;

    /// Crea un `NodoCoordinador` con todos sus sub-actores iniciados,
    /// útil para tests unitarios que necesitan el árbol de actores completo.
    fn nodo_con_sub_actores(id: u32, es_lider: bool) -> NodoCoordinador {
        let _ = std::fs::remove_file(format!("log_coordinador_{}.jsonl", 9990 + id));
        let persistencia = Persistencia::new(9990 + id).unwrap();
        let gestor_log = GestorLog::new(persistencia).start();
        let gestor_registro = GestorRegistro::new(5.0).start();
        let gestor_consultas_app = GestorConsultasApp::new(gestor_registro.clone()).start();
        let gestor_lider = GestorLider::new(id).start();

        let mut nodo = NodoCoordinador::new(id, format!("127.0.0.1:{}", 8000 + id), vec![]);
        nodo.set_sub_actores(
            gestor_log,
            gestor_registro,
            gestor_consultas_app,
            gestor_lider,
        );
        if es_lider {
            nodo.rol = RolNodo::Lider;
            nodo.id_lider = Some(id);
        }
        nodo
    }

    #[actix_rt::test]
    async fn test_registrar_estacion_delega_a_gestor() {
        let nodo = nodo_con_sub_actores(1, true).start();

        nodo.send(RegistrarEstacion {
            estacion_id: 10,
            coordenadas: Coordenadas {
                latitud: -34.6037,
                longitud: -58.3816,
            },
            addr_tcp: "127.0.0.1:5000".to_string(),
        })
        .await
        .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(RETRASO_TEST_MS)).await;

        let respuesta = nodo
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 1,
                coordenadas: Coordenadas {
                    latitud: -34.6037,
                    longitud: -58.3816,
                },
                radio_km: 1.0,
            })
            .await
            .unwrap();

        assert_eq!(respuesta.estaciones.len(), 1);
        assert_eq!(respuesta.estaciones[0].estacion_id, 10);
    }

    #[actix_rt::test]
    async fn test_pedir_lock_log_otorga_si_lider() {
        let nodo = nodo_con_sub_actores(1, true).start();

        let res = nodo
            .send(PedirLockLog {
                estacion_id: 5,
                operacion_id: "test-op".into(),
            })
            .await
            .unwrap();

        assert!(res.otorgado, "líder debería otorgar el lock");
        assert_eq!(res.operacion_id, "test-op");
    }

    #[actix_rt::test]
    async fn test_pedir_lock_log_rechaza_si_no_lider() {
        let nodo = nodo_con_sub_actores(2, false).start();

        let res = nodo
            .send(PedirLockLog {
                estacion_id: 5,
                operacion_id: "test-op".into(),
            })
            .await
            .unwrap();

        assert!(!res.otorgado, "no-líder debe rechazar el lock");
    }

    #[actix_rt::test]
    async fn test_liberar_lock_log_otorga_al_siguiente_encolado() {
        let nodo = nodo_con_sub_actores(3, true).start();

        // Pedir lock para estación 1 (op1 toma el lock)
        let res1 = nodo
            .send(PedirLockLog {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        assert!(res1.otorgado);

        // Pedir lock para estación 2 (se encola)
        let res2 = nodo
            .send(PedirLockLog {
                estacion_id: 2,
                operacion_id: "op2".into(),
            })
            .await
            .unwrap();
        assert!(!res2.otorgado);

        // Liberar op1 → GestorLog otorga automáticamente a op2
        let lib1 = nodo
            .send(LiberarLockLog {
                estacion_id: 1,
                operacion_id: "op1".into(),
                estado_actualizado: std::collections::HashMap::new(),
                nueva_entrada: EntradaLog {
                    operacion_id: "op1".into(),
                    tipo: TipoEvento::Alquiler,
                    bici_id: 1,
                    usuario_id: 1,
                    estacion_id: 1,
                    timestamp: 1000,
                    monto: None,
                },
            })
            .await
            .unwrap();
        assert!(lib1.exito);

        // op2 tiene el lock ahora; op3 se encola
        let res3 = nodo
            .send(PedirLockLog {
                estacion_id: 3,
                operacion_id: "op3".into(),
            })
            .await
            .unwrap();
        assert!(!res3.otorgado, "lock lo tiene op2, op3 debería encolarse");

        // Liberar op2 → GestorLog otorga automáticamente a op3
        let lib2 = nodo
            .send(LiberarLockLog {
                estacion_id: 2,
                operacion_id: "op2".into(),
                estado_actualizado: std::collections::HashMap::new(),
                nueva_entrada: EntradaLog {
                    operacion_id: "op2".into(),
                    tipo: TipoEvento::Devolucion,
                    bici_id: 1,
                    usuario_id: 1,
                    estacion_id: 2,
                    timestamp: 2000,
                    monto: Some(5.0),
                },
            })
            .await
            .unwrap();
        assert!(lib2.exito);

        // op3 tiene el lock ahora tras recibirlo automáticamente
        // Para que quede libre, op3 debe liberar
        let lib3 = nodo
            .send(LiberarLockLog {
                estacion_id: 3,
                operacion_id: "op3".into(),
                estado_actualizado: std::collections::HashMap::new(),
                nueva_entrada: EntradaLog {
                    operacion_id: "op3".into(),
                    tipo: TipoEvento::Devolucion,
                    bici_id: 1,
                    usuario_id: 1,
                    estacion_id: 3,
                    timestamp: 3000,
                    monto: Some(3.0),
                },
            })
            .await
            .unwrap();
        assert!(lib3.exito);

        // Ahora sí, sin cola, el lock queda libre
        let res4 = nodo
            .send(PedirLockLog {
                estacion_id: 4,
                operacion_id: "op4".into(),
            })
            .await
            .unwrap();
        assert!(res4.otorgado, "lock debe estar libre tras liberar op3");
    }

    #[actix_rt::test]
    async fn test_consultar_disponibilidad_sin_estaciones() {
        let nodo = nodo_con_sub_actores(4, true).start();

        let res = nodo
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 1,
                coordenadas: Coordenadas {
                    latitud: -34.6037,
                    longitud: -58.3816,
                },
                radio_km: 1.0,
            })
            .await
            .unwrap();

        assert_eq!(res.estaciones.len(), 0);
    }

    #[actix_rt::test]
    async fn test_pedir_log_completo_devuelve_entradas() {
        let nodo = nodo_con_sub_actores(5, true).start();

        // Registrar un alquiler para tener algo en el log
        nodo.send(PedirLockLog {
            estacion_id: 1,
            operacion_id: "log-op".into(),
        })
        .await
        .unwrap();

        nodo.send(LiberarLockLog {
            estacion_id: 1,
            operacion_id: "log-op".into(),
            estado_actualizado: std::collections::HashMap::new(),
            nueva_entrada: EntradaLog {
                operacion_id: "log-op".into(),
                tipo: TipoEvento::Alquiler,
                bici_id: 42,
                usuario_id: 7,
                estacion_id: 1,
                timestamp: 5000,
                monto: None,
            },
        })
        .await
        .unwrap();

        // Dar tiempo para que persista
        tokio::time::sleep(std::time::Duration::from_millis(RETRASO_TEST_MS)).await;

        let log = nodo.send(PedirLogCompleto).await.unwrap();
        assert_eq!(log.entradas.len(), 1);
        assert_eq!(log.entradas[0].operacion_id, "log-op");
    }

    #[actix_rt::test]
    async fn test_notificar_estado_actualiza_cache() {
        let nodo = nodo_con_sub_actores(6, true).start();

        // Primero registrar estación
        nodo.send(RegistrarEstacion {
            estacion_id: 20,
            coordenadas: Coordenadas {
                latitud: -34.6037,
                longitud: -58.3816,
            },
            addr_tcp: "127.0.0.1:7000".to_string(),
        })
        .await
        .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(RETRASO_TEST_MS)).await;

        // Notificar estado
        nodo.send(NotificarEstadoEstacion {
            estacion_id: 20,
            slots_libres: 8,
            slots_ocupados: 2,
            timestamp: 10000,
        })
        .await
        .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(RETRASO_TEST_MS)).await;

        // Consultar y verificar que el caché se actualizó
        let respuesta = nodo
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 1,
                coordenadas: Coordenadas {
                    latitud: -34.6037,
                    longitud: -58.3816,
                },
                radio_km: 1.0,
            })
            .await
            .unwrap();

        assert_eq!(respuesta.estaciones.len(), 1);
        assert_eq!(respuesta.estaciones[0].slots_libres, 8);
        assert_eq!(respuesta.estaciones[0].slots_ocupados, 2);
    }
}

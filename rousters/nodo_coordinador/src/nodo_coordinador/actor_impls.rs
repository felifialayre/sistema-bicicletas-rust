use actix::{Actor, AsyncContext, Context, Handler, Message, MessageResult, ResponseFuture, Running};
use common::*;
use log::info;
use network::{ActorConnected, ErrorConexion, MensajeRecibido};
use serde::{Deserialize, Serialize};

use super::{IniciarEleccion, NotificarFalloNodo, NodoCoordinador};
use crate::gestor_log::{ObtenerLogCompleto, OtorgarLock, ProcesarLiberacion, ResultadoOtorgar};
use crate::gestor_registro::ActualizarEstado;

#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarRecuperacion;

#[derive(Message)]
#[rtype(result = "()")]
pub struct AplicarMerge;

#[derive(Deserialize)]
pub struct PayloadLogCompleto {
    pub nodo_id: u32,
    pub entradas: Vec<common::EntradaLog>,
}

#[derive(Serialize)]
pub struct RespuestaLog<'a> {
    pub nodo_id: u32,
    pub entradas: &'a Vec<common::EntradaLog>,
}

impl Actor for NodoCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        Running::Stop
    }
}

// ── TCP dispatch ─────────────────────────────────────────────

impl Handler<MensajeRecibido> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        match msg.tipo_mensaje.as_str() {
            "LogCompleto" => {
                match serde_json::from_str::<PayloadLogCompleto>(&msg.contenido) {
                    Ok(payload) => {
                        self.handle_log_completo_de_vecino(payload.nodo_id, payload.entradas);
                    }
                    Err(e) => {
                        log::warn!("Nodo {}: no pude parsear LogCompleto: {}", self.id, e);
                    }
                }
            }

            "PedirLogCompleto" => {
                let gestor_log = match &self.gestor_log {
                    Some(addr) => addr.clone(),
                    None => return,
                };
                let handler = msg.handler.clone();
                let nodo_id = self.id;
                
                actix::spawn(async move {
                    let entradas = gestor_log
                        .send(crate::gestor_log::ObtenerLogCompleto)
                        .await
                        .unwrap_or_default();

                    let contenido = serde_json::to_string(&RespuestaLog {
                        nodo_id,
                        entradas: &entradas,
                    })
                    .unwrap_or_default();

                    handler.do_send(network::EnviarMensaje {
                        tipo: "LogCompleto".to_string(),
                        contenido,
                        destino: String::new(),
                    });
                });
            }

            otro => {
                log::warn!("Nodo {}: mensaje desconocido '{}'", self.id, otro);
            }
        }
    }
}

impl Handler<ActorConnected> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: ActorConnected, _ctx: &mut Self::Context) {
        self.agregar_vecino(msg.actor_id, msg.handler);
    }
}

impl Handler<ErrorConexion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
}

// ── Internos ────────────────────────────────────────────────

impl Handler<IniciarEleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: IniciarEleccion, ctx: &mut Self::Context) {
        self.iniciar_eleccion(ctx);
    }
}

impl Handler<NotificarFalloNodo> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: NotificarFalloNodo, _ctx: &mut Self::Context) {}
}

impl Handler<IniciarRecuperacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: IniciarRecuperacion, ctx: &mut Self::Context) {
        self.recuperar_estado_global(ctx);

        ctx.notify_later(AplicarMerge, std::time::Duration::from_secs(5));
    }
}

impl Handler<AplicarMerge> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: AplicarMerge, _ctx: &mut Self::Context) {
        if self.vecinos_pendientes_log.is_empty() && self.logs_recibidos_vecinos.is_empty() {
            return;
        }
        self.aplicar_merge_logs();
    }
}

impl Handler<Eleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: Eleccion, _ctx: &mut Self::Context) {
        self.handle_eleccion(msg.id_nodo, _ctx);
    }
}

impl Handler<OkBully> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: OkBully, _ctx: &mut Self::Context) {
        self.handle_ok_bully();
    }
}

impl Handler<Coordinador> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: Coordinador, _ctx: &mut Self::Context) {
        self.handle_coordinador(msg.id_lider, msg.addr_tcp);
    }
}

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
impl Handler<PedirLockLog> for NodoCoordinador {
    type Result = ResponseFuture<RespuestaLockLog>;

    fn handle(&mut self, msg: PedirLockLog, _ctx: &mut Self::Context) -> Self::Result {
        if self.rol != RolNodo::Lider {
            info!(
                "Nodo {}: rechazo PedirLockLog porque no soy líder",
                self.id
            );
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
            match gestor_log {
                Some(addr) => {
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
                }
                None => {
                    log::warn!("NodoCoordinador: GestorLog no disponible");
                    RespuestaLockLog {
                        operacion_id: msg.operacion_id,
                        otorgado: false,
                        estado_actual: std::collections::HashMap::new(),
                    }
                }
            }
        })
    }
}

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
        Box::pin(async move {
            match gestor_log {
                Some(addr) => {
                    match addr
                        .send(ProcesarLiberacion {
                            estacion_id: msg.estacion_id,
                            operacion_id: msg.operacion_id.clone(),
                            estado_actualizado: msg.estado_actualizado,
                            nueva_entrada: msg.nueva_entrada,
                        })
                        .await
                    {
                        Ok(_) => LockLiberado {
                            operacion_id: msg.operacion_id,
                            exito: true,
                        },
                        Err(_) => LockLiberado {
                            operacion_id: msg.operacion_id,
                            exito: false,
                        },
                    }
                }
                None => {
                    log::warn!("NodoCoordinador: GestorLog no disponible");
                    LockLiberado {
                        operacion_id: msg.operacion_id,
                        exito: false,
                    }
                }
            }
        })
    }
}

impl Handler<RegistrarEstacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEstacion, _ctx: &mut Self::Context) {
        if let Some(ref addr) = self.gestor_registro {
            addr.do_send(crate::gestor_registro::RegistrarEstacion {
                estacion_id: msg.estacion_id,
                coordenadas: msg.coordenadas,
                addr_tcp: msg.addr_tcp,
            });
            info!(
                "Nodo {}: registrada estación {}",
                self.id, msg.estacion_id
            );
        }
    }
}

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
                Some(addr) => match addr.send(msg).await {
                    Ok(resp) => resp,
                    Err(_) => RespuestaDisponibilidadCercana {
                        estaciones: Vec::new(),
                    },
                },
                None => RespuestaDisponibilidadCercana {
                    estaciones: Vec::new(),
                },
            }
        })
    }
}

impl Handler<PedirLogCompleto> for NodoCoordinador {
    type Result = ResponseFuture<LogCompleto>;

    fn handle(&mut self, _msg: PedirLogCompleto, _ctx: &mut Self::Context) -> Self::Result {
        let gestor_log = self.gestor_log.clone();
        Box::pin(async move {
            match gestor_log {
                Some(addr) => {
                    let entradas = addr.send(ObtenerLogCompleto).await.unwrap_or_default();
                    LogCompleto { entradas }
                }
                None => LogCompleto {
                    entradas: Vec::new(),
                },
            }
        })
    }
}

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
    use actix::Actor;
    use crate::gestor_log::GestorLog;
    use crate::gestor_consultas_app::GestorConsultasApp;
    use crate::gestor_lider::GestorLider;
    use crate::gestor_registro::GestorRegistro;
    use crate::persistencia::Persistencia;

    fn nodo_con_sub_actores(id: u32, es_lider: bool) -> NodoCoordinador {
        let _ = std::fs::remove_file(format!("log_coordinador_{}.jsonl", 9990 + id));
        let persistencia = Persistencia::new(9990 + id).unwrap();
        let gestor_log = GestorLog::new(persistencia).start();
        let gestor_registro = GestorRegistro::new(5.0).start();
        let gestor_consultas_app =
            GestorConsultasApp::new(gestor_registro.clone()).start();
        let gestor_lider = GestorLider::new(id).start();

        let mut nodo = NodoCoordinador::new(id, format!("127.0.0.1:{}", 8000 + id), vec![]);
        nodo.set_sub_actores(gestor_log, gestor_registro, gestor_consultas_app, gestor_lider);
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

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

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
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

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

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        // Notificar estado
        nodo.send(NotificarEstadoEstacion {
            estacion_id: 20,
            slots_libres: 8,
            slots_ocupados: 2,
            timestamp: 10000,
        })
        .await
        .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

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

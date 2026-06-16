use actix::{Actor, AsyncContext, Context, Handler, MessageResult, Running};
use common::{
    messages::{
        ConfirmarDevolucion, ConsultarEstado, InfoLider, NotificarEstadoEstacion,
        NuevaEstacionVecina, RegistrarEstacion, ResultadoOperacionLog, SlotLiberado, SlotListo,
        SolicitarAlquiler, SolicitarDevolucion, VecinasExistentes,
    },
    timestamp_secs,
    types::EstadoSlot,
};
use log::info;
use network::{Acceptor, ActorConnected, EnviarMensaje, ErrorConexion, MensajeRecibido, conectar};
use std::time::Duration;

use super::{EstacionActor, MostrarEstado};
use crate::administrador_red::{
    AdministradorRed, ConectarCoordinador, EnviarAlLider, MostrarEstadoRed,
    SolicitarAlquilerCompleto, SolicitarDevolucionCompleto, ToggleConexion,
};
use crate::slot_actor::SlotActor;

/// Intervalo en segundos entre verificaciones periódicas de bicicletas robadas (10 min).
const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(600);

impl Actor for EstacionActor {
    type Context = Context<Self>;

    /// Punto de entrada del actor. Inicializa slots, administrador de red, acceptor TCP,
    /// se conecta al coordinador y programa la verificación periódica de robos.
    fn started(&mut self, ctx: &mut Self::Context) {
        info!("Estación {}: iniciando slots, acceptor y red", self.id);

        // 1. Crear SlotActors
        for i in 0..self.estado_slots.len() {
            let slot = SlotActor::new(u32::try_from(i).unwrap(), ctx.address()).start();
            self.slots.push(slot);
        }
        info!("Estación {}: {} slots creados", self.id, self.slots.len());

        // 2. Crear y arrancar AdministradorRed
        let admin_red = AdministradorRed::new(
            ctx.address(),
            self.addr_procesador_pagos.clone(),
            self.id,
            self.coordinadores.clone(),
        )
        .start();
        self.addr_admin_red = Some(admin_red);
        info!("Estación {}: AdministradorRed iniciado", self.id);

        // 3. Iniciar acceptor TCP para recibir conexiones entrantes
        let bind_addr = self.bind_addr.clone();
        let invocador = ctx.address().recipient();
        let notificar_error = ctx.address().recipient();
        Acceptor::new(bind_addr, invocador, notificar_error).start();
        info!(
            "Estación {}: acceptor TCP iniciado en {}",
            self.id, self.bind_addr
        );

        // 4. Conectarse al primer coordinador para descubrir el líder
        let coord_addr = self.coordinadores.first().cloned();
        let addr_estacion = ctx.address();
        if let Some(coord_addr) = coord_addr {
            actix::spawn(async move {
                info!("Estación: conectando al coordinador {coord_addr}");
                match conectar(
                    &coord_addr,
                    addr_estacion.clone().recipient(),
                    addr_estacion.recipient(),
                )
                .await
                {
                    Ok(handler) => {
                        handler.do_send(EnviarMensaje {
                            tipo: "QuienEsLider".to_string(),
                            contenido: "{}".to_string(),
                            destino: String::new(),
                        });
                        info!("Estación: QuienEsLider enviado a {coord_addr}");
                    }
                    Err(e) => {
                        log::error!("[Estacion] Error conectando al coordinador {coord_addr}: {e}");
                    }
                }
            });
        } else {
            log::warn!("Estación {}: sin coordinadores configurados", self.id);
        }

        // 5. Intervalo de verificación de robos
        ctx.run_interval(INTERVALO_VERIFICACION_ROBOS, |actor, _ctx| {
            actor.verificar_robos();
        });
    }

    /// Se ejecuta al detener el actor. Loguea el evento de parada.
    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        info!("Estación {}: deteniéndose", self.id);
        Running::Stop
    }
}

/// Despacha un mensaje TCP entrante al tipo de operación correspondiente.
impl Handler<MensajeRecibido> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        match msg.tipo_mensaje.as_str() {
            "SolicitarAlquiler" => {
                self.handle_solicitar_alquiler_msg(&msg);
            }
            "SolicitarDevolucion" => {
                self.handle_solicitar_devolucion_msg(&msg);
            }
            "ConfirmarDevolucion" => {
                if let Ok(req) = serde_json::from_str::<ConfirmarDevolucion>(&msg.contenido) {
                    self.handle_confirmar_devolucion(
                        req.bici_id,
                        req.estacion_destino_id,
                        req.timestamp_devolucion,
                        req.monto_final,
                    );
                }
            }
            "InfoLider" => {
                self.handle_info_lider_msg(&msg);
            }
            "NuevaEstacionVecina" => {
                if let Ok(v) = serde_json::from_str::<NuevaEstacionVecina>(&msg.contenido) {
                    info!(
                        "Estación {}: nueva vecina estación {} en {}",
                        self.id, v.estacion_id, v.addr_tcp
                    );
                }
            }
            "VecinasExistentes" => {
                if let Ok(v) = serde_json::from_str::<VecinasExistentes>(&msg.contenido) {
                    info!(
                        "Estación {}: {} vecinas existentes",
                        self.id,
                        v.vecinas.len()
                    );
                }
            }
            "ConsultarEstado" => {
                if let Ok(req) = serde_json::from_str::<ConsultarEstado>(&msg.contenido) {
                    self.handle_consultar_estado(req.consulta_id);
                }
            }
            otro => {
                log::warn!("Estación {}: mensaje TCP desconocido '{}'", self.id, otro);
            }
        }
    }
}

/// Registra una nueva conexión TCP entrante.
impl Handler<ActorConnected> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ActorConnected, _ctx: &mut Self::Context) {
        info!(
            "Estación {}: conexión establecida con {:?} {}",
            self.id, msg.actor_type, msg.actor_id
        );
    }
}

/// Maneja un error de conexión TCP.
impl Handler<ErrorConexion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, _ctx: &mut Self::Context) {
        log::warn!("Estación {}: error de conexión: {}", self.id, msg.error);
    }
}

/// Procesa la notificación de que un slot se ha ocupado (bicicleta detectada).
impl Handler<SlotListo> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: SlotListo, _ctx: &mut Self::Context) {
        info!(
            "Estación {}: slot {} ocupado por bici {}",
            self.id, msg.slot_id, msg.bici_id
        );
    }
}

/// Procesa la notificación de que un slot se ha liberado tras un alquiler.
impl Handler<SlotLiberado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: SlotLiberado, _ctx: &mut Self::Context) {
        info!("Estación {}: slot {} liberado", self.id, msg.slot_id);
    }
}

/// Procesa una solicitud de alquiler de bicicleta.
impl Handler<SolicitarAlquiler> for EstacionActor {
    type Result = MessageResult<SolicitarAlquiler>;

    fn handle(
        &mut self,
        msg: SolicitarAlquiler,
        _ctx: &mut Self::Context,
    ) -> MessageResult<SolicitarAlquiler> {
        MessageResult(self.procesar_alquiler(msg.usuario_id, msg.slot_id))
    }
}

/// Procesa una solicitud de devolución de bicicleta.
impl Handler<SolicitarDevolucion> for EstacionActor {
    type Result = MessageResult<SolicitarDevolucion>;

    fn handle(
        &mut self,
        msg: SolicitarDevolucion,
        _ctx: &mut Self::Context,
    ) -> MessageResult<SolicitarDevolucion> {
        MessageResult(self.procesar_devolucion(msg.usuario_id, msg.bici_id, msg.slot_id))
    }
}

/// Confirma una devolución con los datos finales de pago.
impl Handler<ConfirmarDevolucion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ConfirmarDevolucion, _ctx: &mut Self::Context) {
        self.handle_confirmar_devolucion(
            msg.bici_id,
            msg.estacion_destino_id,
            msg.timestamp_devolucion,
            msg.monto_final,
        );
    }
}

/// Responde con el estado actual de la estación (slots, bicis prestadas).
impl Handler<ConsultarEstado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ConsultarEstado, _ctx: &mut Self::Context) {
        self.handle_consultar_estado(msg.consulta_id);
    }
}

/// Registra una nueva estación vecina notificada por el coordinador.
impl Handler<NuevaEstacionVecina> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: NuevaEstacionVecina, _ctx: &mut Self::Context) {
        info!(
            "Estación {}: notificada de vecina estación {} en {}",
            self.id, msg.estacion_id, msg.addr_tcp
        );
    }
}

/// Procesa la lista de vecinas existentes recibida al registrarse en el coordinador.
impl Handler<VecinasExistentes> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: VecinasExistentes, _ctx: &mut Self::Context) {
        info!(
            "Estación {}: {} vecinas existentes al registrarse",
            self.id,
            msg.vecinas.len()
        );
    }
}

/// Procesa el resultado de una operación contra el log distribuido.
impl Handler<ResultadoOperacionLog> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ResultadoOperacionLog, _ctx: &mut Self::Context) {
        self.handle_resultado_operacion_log(msg.operacion_id, msg.exito);
    }
}

/// Muestra el estado actual de la estación por consola.
impl Handler<MostrarEstado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MostrarEstado, _ctx: &mut Self::Context) {
        let libres = self
            .estado_slots
            .iter()
            .filter(|s| matches!(s, EstadoSlot::Libre))
            .count();
        let ocupados = self
            .estado_slots
            .iter()
            .filter(|s| matches!(s, EstadoSlot::Ocupado(_)))
            .count();
        info!("============================================");
        info!("  ESTACION {} — ESTADO", self.id);
        info!("  Slots: {libres} libres, {ocupados} ocupados");
        info!(
            "  Bicicletas prestadas: {}",
            self.bicicletas_prestadas.len()
        );
        info!("  Bind addr: {}", self.bind_addr);
        info!("============================================");
    }
}

/// Alterna el estado de conexión (online/offline) de la estación.
impl Handler<ToggleConexion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ToggleConexion, _ctx: &mut Self::Context) {
        if let Some(ref admin) = self.addr_admin_red {
            admin.do_send(msg);
        }
    }
}

/// Muestra el estado de la red del administrador de red por consola.
impl Handler<MostrarEstadoRed> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MostrarEstadoRed, _ctx: &mut Self::Context) {
        if let Some(ref admin) = self.addr_admin_red {
            admin.do_send(msg);
        }
    }
}

impl EstacionActor {
    /// Procesa un mensaje TCP de `SolicitarAlquiler`: ejecuta el alquiler localmente,
    /// encola la operación completa en `AdministradorRed` y responde al cliente.
    fn handle_solicitar_alquiler_msg(&mut self, msg: &MensajeRecibido) {
        let handler = msg.handler.clone();
        if let Ok(req) = serde_json::from_str::<SolicitarAlquiler>(&msg.contenido) {
            let mut res = self.procesar_alquiler(req.usuario_id, req.slot_id);
            res.addr_tcp_estacion = Some(self.bind_addr.clone());
            if res.exito {
                if let Some(bici_id) = res.bici_id
                    && let Some(ref admin) = self.addr_admin_red
                {
                    admin.do_send(SolicitarAlquilerCompleto {
                        usuario_id: req.usuario_id,
                        bici_id,
                        slot_id: req.slot_id,
                        transaccion_id: res.transaccion_id.clone().unwrap_or_default(),
                        monto_preautorizado: 0.0,
                    });
                }
                self.notificar_estado_al_coordinador();
            }
            let json = serde_json::to_string(&res).unwrap_or_default();
            info!(
                "Estación {}: respondiendo alquiler slot {} → éxito={}",
                self.id, req.slot_id, res.exito
            );
            handler.do_send(EnviarMensaje {
                tipo: "RespuestaOperacion".to_string(),
                contenido: json,
                destino: String::new(),
            });
        }
    }

    /// Procesa un mensaje TCP de `SolicitarDevolucion`: ejecuta la devolución localmente,
    /// encola la operación completa en `AdministradorRed` y responde al cliente.
    fn handle_solicitar_devolucion_msg(&mut self, msg: &MensajeRecibido) {
        let handler = msg.handler.clone();
        if let Ok(req) = serde_json::from_str::<SolicitarDevolucion>(&msg.contenido) {
            let mut res = self.procesar_devolucion(req.usuario_id, req.bici_id, req.slot_id);
            res.addr_tcp_estacion = Some(self.bind_addr.clone());
            if res.exito {
                if let Some(ref admin) = self.addr_admin_red {
                    admin.do_send(SolicitarDevolucionCompleto {
                        usuario: req.usuario_id,
                        bici: req.bici_id,
                        slot: req.slot_id,
                        transaccion_id: res.transaccion_id.clone().unwrap_or_default(),
                        monto_final: res.monto.unwrap_or(1500.0),
                    });
                }
                self.notificar_estado_al_coordinador();
            }
            let json = serde_json::to_string(&res).unwrap_or_default();
            info!(
                "Estación {}: respondiendo devolución bici {} → éxito={}",
                self.id, req.bici_id, res.exito
            );
            handler.do_send(EnviarMensaje {
                tipo: "RespuestaOperacion".to_string(),
                contenido: json,
                destino: String::new(),
            });
        }
    }

    /// Procesa un mensaje `InfoLider`: actualiza la dirección del líder, conecta
    /// el administrador de red y envía el registro y estado inicial al coordinador.
    fn handle_info_lider_msg(&mut self, msg: &MensajeRecibido) {
        if let Ok(info) = serde_json::from_str::<InfoLider>(&msg.contenido) {
            self.addr_lider_actual = Some(info.addr_tcp_lider.clone());
            info!(
                "Estación {}: líder actual es nodo {} en {}",
                self.id, info.id_lider, info.addr_tcp_lider
            );
            if let Some(ref admin) = self.addr_admin_red {
                admin.do_send(ConectarCoordinador {
                    addr_tcp: info.addr_tcp_lider,
                });

                let json = serde_json::to_string(&RegistrarEstacion {
                    estacion_id: self.id,
                    coordenadas: self.coordenadas.clone(),
                    addr_tcp: self.bind_addr.clone(),
                })
                .unwrap_or_default();
                admin.do_send(EnviarAlLider {
                    tipo: "RegistrarEstacion".to_string(),
                    contenido: json,
                });

                let libres = u32::try_from(
                    self.estado_slots
                        .iter()
                        .filter(|s| matches!(s, EstadoSlot::Libre))
                        .count(),
                )
                .unwrap();
                let ocupados = u32::try_from(self.estado_slots.len()).unwrap() - libres;
                let json2 = serde_json::to_string(&NotificarEstadoEstacion {
                    estacion_id: self.id,
                    slots_libres: libres,
                    slots_ocupados: ocupados,
                    timestamp: timestamp_secs(),
                })
                .unwrap_or_default();
                admin.do_send(EnviarAlLider {
                    tipo: "NotificarEstadoEstacion".to_string(),
                    contenido: json2,
                });
            }
        }
    }

    /// Envía el estado actual de slots (libres/ocupados) al coordinador vía `AdministradorRed`.
    fn notificar_estado_al_coordinador(&self) {
        if let Some(ref admin) = self.addr_admin_red {
            let libres = u32::try_from(
                self.estado_slots
                    .iter()
                    .filter(|s| matches!(s, EstadoSlot::Libre))
                    .count(),
            )
            .unwrap();
            let ocupados = u32::try_from(self.estado_slots.len()).unwrap() - libres;
            admin.do_send(crate::administrador_red::EnviarAlLider {
                tipo: "NotificarEstadoEstacion".to_string(),
                contenido: serde_json::to_string(&NotificarEstadoEstacion {
                    estacion_id: self.id,
                    slots_libres: libres,
                    slots_ocupados: ocupados,
                    timestamp: timestamp_secs(),
                })
                .unwrap_or_default(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use actix::{Actor, Addr};
    use common::{
        messages::{RespuestaOperacion, SolicitarAlquiler, SolicitarDevolucion},
        types::Coordenadas,
    };

    use super::*;

    fn estacion_test(id: u32) -> Addr<EstacionActor> {
        EstacionActor::new(
            id,
            3,
            "127.0.0.1:0".into(),
            Coordenadas {
                latitud: -34.0,
                longitud: -58.0,
            },
            vec!["127.0.0.1:1".into()],
            "127.0.0.1:1".into(),
        )
        .start()
    }

    #[actix_rt::test]
    async fn test_handler_solicitar_alquiler_exitoso() {
        let addr = estacion_test(1);
        let res: RespuestaOperacion = addr
            .send(SolicitarAlquiler {
                usuario_id: 5,
                slot_id: 0,
            })
            .await
            .unwrap();
        assert!(res.exito);
        assert_eq!(res.bici_id, Some(100));
        assert_eq!(res.mensaje, "Alquiler exitoso");
    }

    #[actix_rt::test]
    async fn test_handler_solicitar_alquiler_slot_invalido() {
        let addr = estacion_test(1);
        let res: RespuestaOperacion = addr
            .send(SolicitarAlquiler {
                usuario_id: 5,
                slot_id: 99,
            })
            .await
            .unwrap();
        assert!(!res.exito);
        assert_eq!(res.mensaje, "Slot inválido");
    }

    #[actix_rt::test]
    async fn test_handler_solicitar_devolucion_exitosa() {
        let addr = estacion_test(1);
        let _: RespuestaOperacion = addr
            .send(SolicitarAlquiler {
                usuario_id: 5,
                slot_id: 0,
            })
            .await
            .unwrap();

        // Slot 0 está libre tras el alquiler
        let res: RespuestaOperacion = addr
            .send(SolicitarDevolucion {
                usuario_id: 5,
                bici_id: 100,
                slot_id: 0,
            })
            .await
            .unwrap();
        assert!(res.exito);
        assert_eq!(res.mensaje, "Devolución exitosa");
    }

    #[actix_rt::test]
    async fn test_handler_mostrar_estado_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr.send(MostrarEstado).await.unwrap();
    }

    #[actix_rt::test]
    async fn test_handler_slot_listo_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr
            .send(SlotListo {
                slot_id: 0,
                bici_id: 42,
            })
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_handler_slot_liberado_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr.send(SlotLiberado { slot_id: 0 }).await.unwrap();
    }

    #[actix_rt::test]
    async fn test_handler_consultar_estado_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr.send(ConsultarEstado { consulta_id: 1 }).await.unwrap();
    }

    #[actix_rt::test]
    async fn test_handler_resultado_operacion_log_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr
            .send(ResultadoOperacionLog {
                operacion_id: 1,
                exito: true,
            })
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_handler_toggle_conexion_no_panicea() {
        let addr = estacion_test(1);
        let _: () = addr.send(ToggleConexion { conectado: false }).await.unwrap();
    }
}

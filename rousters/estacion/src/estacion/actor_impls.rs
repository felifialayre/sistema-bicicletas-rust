#![allow(clippy::manual_unwrap_or_default)]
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

const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(600);

impl Actor for EstacionActor {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!("Estación {}: iniciando slots, acceptor y red", self.id);

        // 1. Crear SlotActors
        for i in 0..self.estado_slots.len() {
            let slot = SlotActor::new(i as u32, ctx.address()).start();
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
                info!("Estación: conectando al coordinador {}", coord_addr);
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
                        info!("Estación: QuienEsLider enviado a {}", coord_addr);
                    }
                    Err(e) => {
                        log::error!(
                            "[Estacion] Error conectando al coordinador {}: {}",
                            coord_addr,
                            e
                        );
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

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        info!("Estación {}: deteniéndose", self.id);
        Running::Stop
    }
}

/// Despacha un mensaje TCP entrante al tipo de operación correspondiente.
impl Handler<MensajeRecibido> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
        let handler = msg.handler.clone();
        match msg.tipo_mensaje.as_str() {
            "SolicitarAlquiler" => {
                if let Ok(req) = serde_json::from_str::<SolicitarAlquiler>(&msg.contenido) {
                    let mut res = self.procesar_alquiler(req.usuario_id, req.slot_id);
                    res.addr_tcp_estacion = Some(self.bind_addr.clone());
                    if res.exito {
                        if let Some(bici_id) = res.bici_id {
                            // Iniciar flujo async (PreautorizarPago + NotificarEstado)
                            if let Some(ref admin) = self.addr_admin_red {
                                admin.do_send(SolicitarAlquilerCompleto {
                                    usuario_id: req.usuario_id,
                                    bici_id,
                                    slot_id: req.slot_id,
                                    transaccion_id: match res.transaccion_id.clone() {
                                        Some(v) => v,
                                        None => String::new(),
                                    },
                                    monto_preautorizado: 0.0,
                                });
                            }
                        }
                        // Notificar estado actualizado al coordinador
                        self.notificar_estado_al_coordinador();
                    }
                    let json = match serde_json::to_string(&res) {
                        Ok(s) => s,
                        Err(_) => String::new(),
                    };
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
            "SolicitarDevolucion" => {
                if let Ok(req) = serde_json::from_str::<SolicitarDevolucion>(&msg.contenido) {
                    let mut res =
                        self.procesar_devolucion(req.usuario_id, req.bici_id, req.slot_id);
                    res.addr_tcp_estacion = Some(self.bind_addr.clone());
                    if res.exito {
                        if let Some(ref admin) = self.addr_admin_red {
                            admin.do_send(SolicitarDevolucionCompleto {
                                usuario_id: req.usuario_id,
                                bici_id: req.bici_id,
                                slot_id: req.slot_id,
                                transaccion_id: res.transaccion_id.clone().unwrap_or_default(),
                            });
                        }
                        // Notificar estado actualizado al coordinador
                        self.notificar_estado_al_coordinador();
                    }
                    let json = match serde_json::to_string(&res) {
                        Ok(s) => s,
                        Err(_) => String::new(),
                    };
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
                if let Ok(info) = serde_json::from_str::<InfoLider>(&msg.contenido) {
                    self.addr_lider_actual = Some(info.addr_tcp_lider.clone());
                    info!(
                        "Estación {}: líder actual es nodo {} en {}",
                        self.id, info.id_lider, info.addr_tcp_lider
                    );
                    // Decirle a AdministradorRed que se conecte al líder y
                    // enrutar el registro/estado por él (al líder real).
                    if let Some(ref admin) = self.addr_admin_red {
                        admin.do_send(ConectarCoordinador {
                            addr_tcp: info.addr_tcp_lider.clone(),
                        });

                        // Registrar estación con el líder
                        let json = match serde_json::to_string(&RegistrarEstacion {
                            estacion_id: self.id,
                            coordenadas: self.coordenadas.clone(),
                            addr_tcp: self.bind_addr.clone(),
                        }) {
                            Ok(s) => s,
                            Err(_) => String::new(),
                        };
                        admin.do_send(EnviarAlLider {
                            tipo: "RegistrarEstacion".to_string(),
                            contenido: json,
                        });

                        // Notificar estado inicial
                        let libres = self
                            .estado_slots
                            .iter()
                            .filter(|s| matches!(s, EstadoSlot::Libre))
                            .count() as u32;
                        let ocupados = self.estado_slots.len() as u32 - libres;
                        let json2 = match serde_json::to_string(&NotificarEstadoEstacion {
                            estacion_id: self.id,
                            slots_libres: libres,
                            slots_ocupados: ocupados,
                            timestamp: timestamp_secs(),
                        }) {
                            Ok(s) => s,
                            Err(_) => String::new(),
                        };
                        admin.do_send(EnviarAlLider {
                            tipo: "NotificarEstadoEstacion".to_string(),
                            contenido: json2,
                        });
                    }
                }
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
        info!("  Slots: {} libres, {} ocupados", libres, ocupados);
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
    fn notificar_estado_al_coordinador(&self) {
        if let Some(ref admin) = self.addr_admin_red {
            let libres = self
                .estado_slots
                .iter()
                .filter(|s| matches!(s, EstadoSlot::Libre))
                .count() as u32;
            let ocupados = self.estado_slots.len() as u32 - libres;
            admin.do_send(crate::administrador_red::EnviarAlLider {
                tipo: "NotificarEstadoEstacion".to_string(),
                contenido: match serde_json::to_string(&NotificarEstadoEstacion {
                    estacion_id: self.id,
                    slots_libres: libres,
                    slots_ocupados: ocupados,
                    timestamp: timestamp_secs(),
                }) {
                    Ok(s) => s,
                    Err(_) => String::new(),
                },
            });
        }
    }
}

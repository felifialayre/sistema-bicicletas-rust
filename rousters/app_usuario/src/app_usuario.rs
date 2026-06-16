#![allow(clippy::manual_unwrap_or, clippy::manual_unwrap_or_default)]
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message, MessageResult};
use common::{
    messages::{
        ConsultarDisponibilidadCercana, InfoLider, RespuestaDisponibilidadCercana,
        RespuestaOperacion, SolicitarAlquiler, SolicitarDevolucion,
    },
    timestamp_secs,
    types::{Coordenadas, InfoEstacionDisponibilidad, PrestamoActivo},
};
use log::info;
use network::{CommunicationHandler, EnviarMensaje, ErrorConexion, MensajeRecibido, conectar};
use std::io::{self, Write};

struct SetHandlerLider(Addr<CommunicationHandler>);

impl actix::Message for SetHandlerLider {
    type Result = ();
}

#[derive(Message)]
#[rtype(result = "Vec<InfoEstacionDisponibilidad>")]
struct GetEstaciones;

#[derive(Message)]
#[rtype(result = "Option<(u32, String)>")]
struct GetPrestamoInfo;

#[derive(Message)]
#[rtype(result = "Coordenadas")]
struct GetCoordenadas;

#[derive(Message)]
#[rtype(result = "()")]
struct SetCoordenadas(Coordenadas);

pub struct AppUsuario {
    pub(crate) usuario_id: u32,
    pub(crate) coordenadas: Coordenadas,
    pub(crate) nodos_coordinador: Vec<String>,
    pub(crate) addr_lider_actual: Option<String>,
    pub(crate) prestamo_activo: Option<PrestamoActivo>,
    estaciones_disponibles: Vec<InfoEstacionDisponibilidad>,
    handler_lider: Option<Addr<CommunicationHandler>>,
}

impl AppUsuario {
    pub fn new(usuario_id: u32, nodos_coordinador: Vec<String>) -> Self {
        Self {
            usuario_id,
            coordenadas: Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            nodos_coordinador,
            addr_lider_actual: None,
            prestamo_activo: None,
            estaciones_disponibles: Vec::new(),
            handler_lider: None,
        }
    }

    fn consultar_estaciones(&self) {
        if let Some(ref handler) = self.handler_lider {
            let json = match serde_json::to_string(&ConsultarDisponibilidadCercana {
                usuario_id: self.usuario_id,
                coordenadas: self.coordenadas.clone(),
                radio_km: 10.0,
            }) {
                Ok(s) => s,
                Err(_) => String::new(),
            };
            handler.do_send(EnviarMensaje {
                tipo: "ConsultarDisponibilidadCercana".to_string(),
                contenido: json,
                destino: String::new(),
            });
            println!("Consultando estaciones cercanas...");
        } else {
            println!("No hay conexión con el líder (esperando InfoLider).");
        }
    }
}

impl Actor for AppUsuario {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!(
            "AppUsuario {}: iniciando, coordenadas {:?}",
            self.usuario_id, self.coordenadas
        );

        let addr_usuario = ctx.address();
        let coord_addr = self.nodos_coordinador.first().cloned();
        actix::spawn(async move {
            if let Some(addr) = coord_addr {
                info!("AppUsuario: conectando al coordinador {}", addr);
                match network::conectar(
                    &addr,
                    addr_usuario.clone().recipient(),
                    addr_usuario.recipient(),
                )
                .await
                {
                    Ok(handler) => {
                        handler.do_send(EnviarMensaje {
                            tipo: "QuienEsLider".to_string(),
                            contenido: "{}".to_string(),
                            destino: String::new(),
                        });
                        info!("AppUsuario: QuienEsLider enviado a coordinador");
                    }
                    Err(e) => {
                        log::error!("AppUsuario: no pudo conectar al coordinador: {}", e);
                    }
                }
            }
        });

        let addr = ctx.address();
        let user_id = self.usuario_id;
        actix::spawn(async move {
            loop {
                println!("\n=== APP USUARIO {} ===", user_id);
                println!("1. Consultar estaciones cercanas");
                println!("2. Alquilar bicicleta");
                println!("3. Devolver bicicleta");
                println!("4. Actualizar coordenadas");
                println!("5. Salir");
                print!("Opción: ");
                io::stdout().flush().ok();

                let input = match leer_linea().await {
                    Some(s) => s,
                    None => break,
                };
                let opcion = input.trim().to_string();

                match opcion.as_str() {
                    "1" => {
                        let coords = match addr.send(GetCoordenadas).await {
                            Ok(c) => c,
                            Err(_) => Coordenadas {
                                latitud: 0.0,
                                longitud: 0.0,
                            },
                        };
                        let estaciones = match addr.send(GetEstaciones).await {
                            Ok(v) => v,
                            Err(_) => Vec::new(),
                        };
                        println!(
                            "Coordenadas actuales: lat={}, lng={}",
                            coords.latitud, coords.longitud
                        );
                        if estaciones.is_empty() {
                            println!("(sin estaciones en caché, consultando líder...)");
                        }
                        addr.do_send(ConsultarEstaciones);
                    }
                    "2" => {
                        if addr.send(GetPrestamoInfo).await.ok().flatten().is_some() {
                            println!(
                                "Ya tiene un préstamo activo. Debe devolver la bicicleta antes de alquilar otra."
                            );
                            continue;
                        }
                        let mut estaciones = match addr.send(GetEstaciones).await {
                            Ok(v) => v,
                            Err(_) => Vec::new(),
                        };
                        let coords = match addr.send(GetCoordenadas).await {
                            Ok(c) => c,
                            Err(_) => Coordenadas {
                                latitud: 0.0,
                                longitud: 0.0,
                            },
                        };
                        if estaciones.is_empty() {
                            println!("No hay estaciones disponibles. Use opción 1 primero.");
                            continue;
                        }
                        estaciones.sort_by(|a, b| {
                            let da = (a.coordenadas.latitud - coords.latitud).powi(2)
                                + (a.coordenadas.longitud - coords.longitud).powi(2);
                            let db = (b.coordenadas.latitud - coords.latitud).powi(2)
                                + (b.coordenadas.longitud - coords.longitud).powi(2);
                            match da.partial_cmp(&db) {
                                Some(ord) => ord,
                                None => std::cmp::Ordering::Equal,
                            }
                        });
                        let est = &estaciones[0];
                        println!(
                            "Estación más cercana: #{} ({} libres, {} ocupados) — {}",
                            est.estacion_id, est.slots_libres, est.slots_ocupados, est.addr_tcp
                        );
                        let max_slot = est.slots_libres + est.slots_ocupados - 1;
                        print!("Ingrese slot_id (0-{}): ", max_slot);
                        io::stdout().flush().ok();
                        let slot = match leer_linea().await {
                            Some(s) => s,
                            None => break,
                        };
                        let slot_id: u32 = match slot.trim().parse() {
                            Ok(id) => id,
                            Err(_) => 0,
                        };
                        let json = match serde_json::to_string(&SolicitarAlquiler {
                            usuario_id: user_id,
                            slot_id,
                        }) {
                            Ok(j) => j,
                            Err(_) => String::new(),
                        };
                        match conectar(
                            &est.addr_tcp,
                            addr.clone().recipient(),
                            addr.clone().recipient(),
                        )
                        .await
                        {
                            Ok(handler) => {
                                handler.do_send(EnviarMensaje {
                                    tipo: "SolicitarAlquiler".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                                info!("AppUsuario: SolicitarAlquiler enviado a {}", est.addr_tcp);
                            }
                            Err(e) => log::error!(
                                "AppUsuario: no pudo conectar a estación {}: {}",
                                est.addr_tcp,
                                e
                            ),
                        }
                    }
                    "3" => {
                        let prestamo = addr.send(GetPrestamoInfo).await.ok().flatten();
                        let mut estaciones = match addr.send(GetEstaciones).await {
                            Ok(v) => v,
                            Err(_) => Vec::new(),
                        };
                        let coords = match addr.send(GetCoordenadas).await {
                            Ok(c) => c,
                            Err(_) => Coordenadas {
                                latitud: 0.0,
                                longitud: 0.0,
                            },
                        };
                        if estaciones.is_empty() {
                            println!("No hay estaciones disponibles. Use opción 1 primero.");
                            continue;
                        }
                        estaciones.sort_by(|a, b| {
                            let da = (a.coordenadas.latitud - coords.latitud).powi(2)
                                + (a.coordenadas.longitud - coords.longitud).powi(2);
                            let db = (b.coordenadas.latitud - coords.latitud).powi(2)
                                + (b.coordenadas.longitud - coords.longitud).powi(2);
                            match da.partial_cmp(&db) {
                                Some(ord) => ord,
                                None => std::cmp::Ordering::Equal,
                            }
                        });
                        let est = &estaciones[0];
                        println!(
                            "Estación más cercana: #{} ({} libres, {} ocupados) — {}",
                            est.estacion_id, est.slots_libres, est.slots_ocupados, est.addr_tcp
                        );
                        let bici_id = if let Some((bici_id, _addr)) = prestamo {
                            println!("Devolviendo bicicleta #{} (préstamo activo)", bici_id);
                            bici_id
                        } else {
                            print!("Ingrese bici_id a devolver: ");
                            io::stdout().flush().ok();
                            let bici = match leer_linea().await {
                                Some(s) => s,
                                None => break,
                            };
                            match bici.trim().parse() {
                                Ok(id) => id,
                                Err(_) => 0,
                            }
                        };
                        let max_slot = est.slots_libres + est.slots_ocupados - 1;
                        print!("Ingrese slot_id (0-{}): ", max_slot);
                        io::stdout().flush().ok();
                        let slot = match leer_linea().await {
                            Some(s) => s,
                            None => break,
                        };
                        let slot_id: u32 = match slot.trim().parse() {
                            Ok(id) => id,
                            Err(_) => 0,
                        };
                        let json = match serde_json::to_string(&SolicitarDevolucion {
                            usuario_id: user_id,
                            bici_id,
                            slot_id,
                        }) {
                            Ok(j) => j,
                            Err(_) => String::new(),
                        };
                        match conectar(
                            &est.addr_tcp,
                            addr.clone().recipient(),
                            addr.clone().recipient(),
                        )
                        .await
                        {
                            Ok(handler) => {
                                handler.do_send(EnviarMensaje {
                                    tipo: "SolicitarDevolucion".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                                info!("AppUsuario: SolicitarDevolucion enviado a {}", est.addr_tcp);
                            }
                            Err(e) => log::error!(
                                "AppUsuario: no pudo conectar a estación {}: {}",
                                est.addr_tcp,
                                e
                            ),
                        }
                    }
                    "4" => {
                        println!("Ingrese nueva latitud (ej: -34.6037): ");
                        let lat = match leer_linea().await {
                            Some(s) => s,
                            None => break,
                        };
                        let latitud: f64 = match lat.trim().parse() {
                            Ok(l) => l,
                            Err(_) => 0.0,
                        };
                        println!("Ingrese nueva longitud (ej: -58.3816): ");
                        let lng = match leer_linea().await {
                            Some(s) => s,
                            None => break,
                        };
                        let longitud: f64 = match lng.trim().parse() {
                            Ok(l) => l,
                            Err(_) => 0.0,
                        };
                        addr.do_send(SetCoordenadas(Coordenadas { latitud, longitud }));
                        println!(
                            "Coordenadas actualizadas. Consulte estaciones (opción 1) para ver cambios."
                        );
                    }
                    "5" => {
                        println!("Saliendo...");
                        break;
                    }
                    _ => {
                        println!("Opción inválida");
                    }
                }
            }
        });
    }
}

/// Lee una línea de stdin sin bloquear el runtime: la lectura corre en un
/// hilo del pool de `spawn_blocking`, y el `.await` cede el control al event
/// loop para que procese mensajes TCP mientras el usuario teclea.
async fn leer_linea() -> Option<String> {
    tokio::task::spawn_blocking(|| {
        let mut s = String::new();
        match std::io::stdin().read_line(&mut s) {
            Ok(0) | Err(_) => None, // EOF o error
            Ok(_) => Some(s),
        }
    })
    .await
    .ok()
    .flatten()
}

// ── Mensajes internos ──────────────────────────────────────

#[derive(Message)]
#[rtype(result = "()")]
struct ConsultarEstaciones;

// ── Handlers ───────────────────────────────────────────────

/// Inicia una consulta de estaciones cercanas al líder.
impl Handler<ConsultarEstaciones> for AppUsuario {
    type Result = ();

    fn handle(&mut self, _msg: ConsultarEstaciones, _ctx: &mut Self::Context) {
        self.consultar_estaciones();
    }
}

/// Actualiza las coordenadas del usuario.
impl Handler<SetCoordenadas> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: SetCoordenadas, _ctx: &mut Self::Context) {
        self.coordenadas = msg.0;
        info!(
            "AppUsuario {}: coordenadas actualizadas a {:?}",
            self.usuario_id, self.coordenadas
        );
    }
}

/// Devuelve las coordenadas actuales del usuario.
impl Handler<GetCoordenadas> for AppUsuario {
    type Result = MessageResult<GetCoordenadas>;

    fn handle(&mut self, _msg: GetCoordenadas, _ctx: &mut Self::Context) -> Self::Result {
        MessageResult(self.coordenadas.clone())
    }
}

/// Devuelve las estaciones disponibles en caché.
impl Handler<GetEstaciones> for AppUsuario {
    type Result = MessageResult<GetEstaciones>;

    fn handle(&mut self, _msg: GetEstaciones, _ctx: &mut Self::Context) -> Self::Result {
        MessageResult(self.estaciones_disponibles.clone())
    }
}

/// Devuelve la información del préstamo activo, si existe.
impl Handler<GetPrestamoInfo> for AppUsuario {
    type Result = MessageResult<GetPrestamoInfo>;

    fn handle(&mut self, _msg: GetPrestamoInfo, _ctx: &mut Self::Context) -> Self::Result {
        MessageResult(
            self.prestamo_activo
                .as_ref()
                .map(|p| (p.bici_id, p.addr_tcp_origen.clone())),
        )
    }
}

/// Despacha un mensaje TCP entrante (info líder, disponibilidad, resultado de operación).
impl Handler<MensajeRecibido> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: MensajeRecibido, ctx: &mut Self::Context) {
        match msg.tipo_mensaje.as_str() {
            "InfoLider" => {
                if let Ok(info) = serde_json::from_str::<InfoLider>(&msg.contenido) {
                    self.addr_lider_actual = Some(info.addr_tcp_lider.clone());
                    info!(
                        "AppUsuario {}: líder es nodo {} en {}",
                        self.usuario_id, info.id_lider, info.addr_tcp_lider
                    );
                    let lider_addr = info.addr_tcp_lider.clone();
                    let addr_user = ctx.address();
                    let addr_user2 = addr_user.clone();
                    let coords = self.coordenadas.clone();
                    actix::spawn(async move {
                        match network::conectar(
                            &lider_addr,
                            addr_user.clone().recipient(),
                            addr_user.recipient(),
                        )
                        .await
                        {
                            Ok(h) => {
                                let json =
                                    match serde_json::to_string(&ConsultarDisponibilidadCercana {
                                        usuario_id: 0,
                                        coordenadas: coords,
                                        radio_km: 10.0,
                                    }) {
                                        Ok(s) => s,
                                        Err(_) => String::new(),
                                    };
                                h.do_send(EnviarMensaje {
                                    tipo: "ConsultarDisponibilidadCercana".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                                addr_user2.do_send(SetHandlerLider(h));
                                info!("AppUsuario: conectado al líder en {}", lider_addr);
                            }
                            Err(e) => log::error!("AppUsuario: error conectando al líder: {}", e),
                        }
                    });
                }
            }
            "RespuestaDisponibilidadCercana" => {
                if let Ok(resp) =
                    serde_json::from_str::<RespuestaDisponibilidadCercana>(&msg.contenido)
                {
                    self.estaciones_disponibles = resp.estaciones;
                    println!("\n=== ESTACIONES CERCANAS ===");
                    if self.estaciones_disponibles.is_empty() {
                        println!("No hay estaciones disponibles cerca.");
                    } else {
                        for (i, est) in self.estaciones_disponibles.iter().enumerate() {
                            println!(
                                "{}. Estación #{} - {} libres, {} ocupados - ({}, {}) - {}",
                                i + 1,
                                est.estacion_id,
                                est.slots_libres,
                                est.slots_ocupados,
                                est.coordenadas.latitud,
                                est.coordenadas.longitud,
                                est.addr_tcp
                            );
                        }
                    }
                    println!("============================\n");
                }
            }
            "RespuestaOperacion" => {
                if let Ok(resp) = serde_json::from_str::<RespuestaOperacion>(&msg.contenido) {
                    if resp.exito {
                        if let Some(bici_id) = resp.bici_id {
                            self.prestamo_activo = Some(PrestamoActivo {
                                bici_id,
                                estacion_origen_id: 0,
                                addr_tcp_origen: match resp.addr_tcp_estacion.clone() {
                                    Some(v) => v,
                                    None => String::new(),
                                },
                                timestamp_inicio: timestamp_secs(),
                                transaccion_id: match resp.transaccion_id {
                                    Some(v) => v,
                                    None => String::new(),
                                },
                            });
                            println!("¡Alquiler exitoso! Bicicleta #{} alquilada.", bici_id);
                        } else {
                            self.prestamo_activo = None;
                            println!("Devolución exitosa. ¡Gracias!");
                        }
                    } else {
                        println!("Operación fallida: {}", resp.mensaje);
                    }
                }
            }
            otro => {
                log::warn!(
                    "AppUsuario {}: mensaje TCP desconocido '{}'",
                    self.usuario_id,
                    otro
                );
            }
        }
    }
}

/// Maneja un error de conexión TCP.
impl Handler<ErrorConexion> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: ErrorConexion, _ctx: &mut Self::Context) {
        log::warn!(
            "AppUsuario {}: error de conexión: {}",
            self.usuario_id,
            msg.error
        );
    }
}

/// Establece el handler de comunicación con el líder.
impl Handler<SetHandlerLider> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: SetHandlerLider, _ctx: &mut Self::Context) {
        self.handler_lider = Some(msg.0);
        info!(
            "AppUsuario {}: handler del líder establecido",
            self.usuario_id
        );
    }
}

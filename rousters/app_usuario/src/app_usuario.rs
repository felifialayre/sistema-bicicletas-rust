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
use network::{conectar, CommunicationHandler, EnviarMensaje, ErrorConexion, MensajeRecibido};
use std::cmp::Ordering;
use std::io::{self, Write};

/// Mensaje interno para establecer el handler de comunicación con el líder.
struct SetHandlerLider(Addr<CommunicationHandler>);

impl Message for SetHandlerLider {
    type Result = ();
}

/// Mensaje interno para obtener la lista de estaciones disponibles en caché.
#[derive(Message)]
#[rtype(result = "Vec<InfoEstacionDisponibilidad>")]
struct GetEstaciones;

/// Mensaje interno para obtener información del préstamo activo (bici_id, addr_tcp).
#[derive(Message)]
#[rtype(result = "Option<(u32, String)>")]
struct GetPrestamoInfo;

/// Mensaje interno para obtener las coordenadas actuales del usuario.
#[derive(Message)]
#[rtype(result = "Coordenadas")]
struct GetCoordenadas;

/// Mensaje interno para actualizar las coordenadas del usuario.
#[derive(Message)]
#[rtype(result = "()")]
struct SetCoordenadas(Coordenadas);

/// Actor principal de la aplicación de usuario.
///
/// Gestiona la interacción del usuario con el sistema de bicicletas compartidas:
/// consulta de estaciones cercanas, alquiler y devolución de bicicletas.
pub struct AppUsuario {
    /// Identificador único del usuario.
    pub(crate) usuario_id: u32,
    /// Coordenadas geográficas actuales del usuario.
    pub(crate) coordenadas: Coordenadas,
    /// Direcciones de los nodos coordinadores conocidos.
    pub(crate) nodos_coordinador: Vec<String>,
    /// Dirección TCP del líder actual, si se conoce.
    pub(crate) addr_lider_actual: Option<String>,
    /// Préstamo activo del usuario, si existe.
    pub(crate) prestamo_activo: Option<PrestamoActivo>,
    /// Caché de estaciones disponibles recibidas del líder.
    estaciones_disponibles: Vec<InfoEstacionDisponibilidad>,
    /// Handler de comunicación con el líder.
    handler_lider: Option<Addr<CommunicationHandler>>,
}

impl AppUsuario {
    /// Crea un nuevo `AppUsuario` sin conexión ni préstamo activo.
    pub const fn new(usuario_id: u32, nodos_coordinador: Vec<String>) -> Self {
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

    /// Envía una consulta de disponibilidad al líder si hay conexión activa.
    fn consultar_estaciones(&self) {
        if let Some(ref handler) = self.handler_lider {
            let json = serde_json::to_string(&ConsultarDisponibilidadCercana {
                usuario_id: self.usuario_id,
                coordenadas: self.coordenadas.clone(),
                radio_km: 10.0,
            })
            .unwrap_or_else(|_| String::new());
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

    #[allow(clippy::too_many_lines)]
    /// Punto de entrada del actor. Conecta con el coordinador, envía `QuienEsLider`,
    /// y lanza el loop interactivo de menú por consola.
    fn started(&mut self, ctx: &mut Self::Context) {
        info!(
            "AppUsuario {}: iniciando, coordenadas {:?}",
            self.usuario_id, self.coordenadas
        );

        let addr_usuario = ctx.address();
        let coord_addr = self.nodos_coordinador.first().cloned();
        actix::spawn(async move {
            if let Some(addr) = coord_addr {
                info!("AppUsuario: conectando al coordinador {addr}");
                match conectar(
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
                        log::error!("AppUsuario: no pudo conectar al coordinador: {e}");
                    }
                }
            }
        });

        let addr = ctx.address();
        let user_id = self.usuario_id;
        actix::spawn(async move {
            loop {
                println!("\n=== APP USUARIO {user_id} ===");
                println!("1. Consultar estaciones cercanas");
                println!("2. Alquilar bicicleta");
                println!("3. Devolver bicicleta");
                println!("4. Actualizar coordenadas");
                println!("5. Salir");
                print!("Opción: ");
                io::stdout().flush().ok();

                let Some(input) = leer_linea().await else {
                    break;
                };
                let opcion = input.trim().to_string();

                match opcion.as_str() {
                    "1" => {
                        let _coords: Coordenadas =
                            addr.send(GetCoordenadas).await.unwrap_or(Coordenadas {
                                latitud: 0.0,
                                longitud: 0.0,
                            });
                        let estaciones: Vec<InfoEstacionDisponibilidad> =
                            addr.send(GetEstaciones).await.unwrap_or_default();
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
                        let Some(est) = seleccionar_estacion_cercana(&addr).await else {
                            continue;
                        };
                        let max_slot = est.slots_libres + est.slots_ocupados - 1;
                        print!("Ingrese slot_id (0-{max_slot}): ");
                        io::stdout().flush().ok();
                        let Some(slot) = leer_linea().await else {
                            break;
                        };
                        let slot_id: u32 = slot.trim().parse().unwrap_or_default();
                        let json = serde_json::to_string(&SolicitarAlquiler {
                            usuario_id: user_id,
                            slot_id,
                        })
                        .unwrap_or_default();
                        enviar_a_estacion(&addr, &est.addr_tcp, "SolicitarAlquiler", json).await;
                    }
                    "3" => {
                        let prestamo = addr.send(GetPrestamoInfo).await.ok().flatten();
                        let Some(est) = seleccionar_estacion_cercana(&addr).await else {
                            continue;
                        };
                        let bici_id = if let Some((bici_id, _addr)) = prestamo {
                            println!("Devolviendo bicicleta #{bici_id} (préstamo activo)");
                            bici_id
                        } else {
                            print!("Ingrese bici_id a devolver: ");
                            io::stdout().flush().ok();
                            let Some(bici) = leer_linea().await else {
                                break;
                            };
                            bici.trim().parse().unwrap_or_default()
                        };
                        let max_slot = est.slots_libres + est.slots_ocupados - 1;
                        print!("Ingrese slot_id (0-{max_slot}): ");
                        io::stdout().flush().ok();
                        let Some(slot) = leer_linea().await else {
                            break;
                        };
                        let slot_id: u32 = slot.trim().parse().unwrap_or_default();
                        let json = serde_json::to_string(&SolicitarDevolucion {
                            usuario_id: user_id,
                            bici_id,
                            slot_id,
                        })
                        .unwrap_or_default();
                        enviar_a_estacion(&addr, &est.addr_tcp, "SolicitarDevolucion", json).await;
                    }
                    "4" => {
                        println!("Ingrese nueva latitud (ej: -34.6037): ");
                        let Some(lat) = leer_linea().await else { break };
                        let latitud: f64 = lat.trim().parse().unwrap_or(0.0);
                        println!("Ingrese nueva longitud (ej: -58.3816): ");
                        let Some(lng) = leer_linea().await else { break };
                        let longitud: f64 = lng.trim().parse().unwrap_or(0.0);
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

/// Ordena las estaciones por distancia euclídea aproximada a las coordenadas dadas.
fn ordenar_estaciones_por_distancia(
    estaciones: &mut [InfoEstacionDisponibilidad],
    coords: &Coordenadas,
) {
    estaciones.sort_by(|a, b| {
        let da = (a.coordenadas.longitud - coords.longitud).mul_add(
            a.coordenadas.longitud - coords.longitud,
            (a.coordenadas.latitud - coords.latitud).powi(2),
        );
        let db = (b.coordenadas.longitud - coords.longitud).mul_add(
            b.coordenadas.longitud - coords.longitud,
            (b.coordenadas.latitud - coords.latitud).powi(2),
        );
        da.partial_cmp(&db)
            .map_or(Ordering::Equal, |ord| ord)
    });
}

/// Obtiene las estaciones en caché, las ordena por distancia y devuelve la más cercana.
async fn seleccionar_estacion_cercana(
    addr: &Addr<AppUsuario>,
) -> Option<InfoEstacionDisponibilidad> {
    let mut estaciones: Vec<InfoEstacionDisponibilidad> =
        addr.send(GetEstaciones).await.unwrap_or_default();
    let coords = addr.send(GetCoordenadas).await.unwrap_or(Coordenadas {
        latitud: 0.0,
        longitud: 0.0,
    });
    if estaciones.is_empty() {
        println!("No hay estaciones disponibles. Use opción 1 primero.");
        return None;
    }
    ordenar_estaciones_por_distancia(&mut estaciones, &coords);
    let est = estaciones.remove(0);
    println!(
        "Estación más cercana: #{} ({} libres, {} ocupados) — {}",
        est.estacion_id, est.slots_libres, est.slots_ocupados, est.addr_tcp
    );
    Some(est)
}

/// Conecta a una estación por TCP y envía un mensaje (alquiler o devolución).
async fn enviar_a_estacion(
    addr: &Addr<AppUsuario>,
    addr_tcp: &str,
    tipo: &str,
    contenido: String,
) {
    match conectar(
        addr_tcp,
        addr.clone().recipient(),
        addr.clone().recipient(),
    )
    .await
    {
        Ok(handler) => {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido,
                destino: String::new(),
            });
            info!("AppUsuario: {tipo} enviado a {addr_tcp}");
        }
        Err(e) => log::error!("AppUsuario: no pudo conectar a estación {addr_tcp}: {e}"),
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

// Mensajes internos ---------------------------------------------

/// Mensaje interno que dispara una consulta de estaciones cercanas al líder.
#[derive(Message)]
#[rtype(result = "()")]
struct ConsultarEstaciones;

/// Mensaje interno para reintentar el descubrimiento del líder tras una conexión fallida.
#[derive(Message)]
#[rtype(result = "()")]
struct ReintentarDescubrirLider;

// Handlers ---------------------------------------------

/// Inicia una consulta de estaciones cercanas al líder.
impl Handler<ConsultarEstaciones> for AppUsuario {
    type Result = ();

    fn handle(&mut self, _msg: ConsultarEstaciones, _ctx: &mut Self::Context) {
        self.consultar_estaciones();
    }
}

/// Reintenta descubrir el líder enviando `QuienEsLider` al primer coordinador.
impl Handler<ReintentarDescubrirLider> for AppUsuario {
    type Result = ();

    fn handle(&mut self, _msg: ReintentarDescubrirLider, ctx: &mut Self::Context) {
        let addr_user = ctx.address();
        if let Some(coord_addr) = self.nodos_coordinador.first().cloned() {
            actix::spawn(async move {
                match conectar(
                    &coord_addr,
                    addr_user.clone().recipient(),
                    addr_user.recipient(),
                )
                .await
                {
                    Ok(handler) => {
                        handler.do_send(EnviarMensaje {
                            tipo: "QuienEsLider".to_string(),
                            contenido: "{}".to_string(),
                            destino: String::new(),
                        });
                        info!("AppUsuario: QuienEsLider reenviado a {coord_addr}");
                    }
                    Err(e) => {
                        log::error!("AppUsuario: no se pudo reconectar con {coord_addr}: {e}");
                    }
                }
            });
        }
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
                    let lider_addr = info.addr_tcp_lider;
                    let addr_user = ctx.address();
                    let addr_user2 = addr_user.clone();
                    let coords = self.coordenadas.clone();
                    actix::spawn(async move {
                        match conectar(
                            &lider_addr,
                            addr_user.clone().recipient(),
                            addr_user.recipient(),
                        )
                        .await
                        {
                            Ok(h) => {
                                let json = serde_json::to_string(&ConsultarDisponibilidadCercana {
                                    usuario_id: 0,
                                    coordenadas: coords,
                                    radio_km: 10.0,
                                })
                                .unwrap_or_default();
                                h.do_send(EnviarMensaje {
                                    tipo: "ConsultarDisponibilidadCercana".to_string(),
                                    contenido: json,
                                    destino: String::new(),
                                });
                                addr_user2.do_send(SetHandlerLider(h));
                                info!("AppUsuario: conectado al líder en {lider_addr}");
                            }
                            Err(e) => {
                                log::error!(
                                    "AppUsuario: error conectando al líder {lider_addr}: {e}, reintentando..."
                                );
                                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                                addr_user2.do_send(ReintentarDescubrirLider);
                            }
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
                                addr_tcp_origen: resp.addr_tcp_estacion.clone().unwrap_or_default(),
                                timestamp_inicio: timestamp_secs(),
                                transaccion_id: resp.transaccion_id.unwrap_or_default(),
                            });
                            println!("¡Alquiler exitoso! Bicicleta #{bici_id} alquilada.");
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

    fn handle(&mut self, msg: ErrorConexion, ctx: &mut Self::Context) {
        let es_lider = self.handler_lider.as_ref() == Some(&msg.handler);
        log::warn!(
            "AppUsuario {}: error de conexión con {}: {}",
            self.usuario_id,
            if es_lider { "el líder" } else { "un peer" },
            msg.error,
        );

        if es_lider {
            self.handler_lider = None;
            self.addr_lider_actual = None;

            let addr_user = ctx.address();
            if let Some(coord_addr) = self.nodos_coordinador.first().cloned() {
                actix::spawn(async move {
                    match conectar(
                        &coord_addr,
                        addr_user.clone().recipient(),
                        addr_user.recipient(),
                    )
                    .await
                    {
                        Ok(handler) => {
                            handler.do_send(EnviarMensaje {
                                tipo: "QuienEsLider".to_string(),
                                contenido: "{}".to_string(),
                                destino: String::new(),
                            });
                            info!("AppUsuario: QuienEsLider enviado a {coord_addr} tras pérdida de líder");
                        }
                        Err(e) => {
                            log::error!(
                                "AppUsuario: no se pudo reconectar con {coord_addr}: {e}"
                            );
                        }
                    }
                });
            }
        }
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

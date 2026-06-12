use actix::{Actor, Context, Handler};
use common::{
    timestamp_secs, Coordenadas, InfoLider, PrestamoActivo, RespuestaDisponibilidadCercana,
    RespuestaOperacion,
};
use log::warn;

use crate::error::AppUsuarioError;

/// Actor que simula la aplicación móvil de un usuario.
///
/// Se conecta al clúster coordinador para consultar estaciones cercanas
/// y alquilar o devolver bicicletas. Mantiene el estado del préstamo
/// activo si corresponde.
#[allow(dead_code)]
pub struct AppUsuario {
    /// Identificador único del usuario.
    pub(crate) usuario_id: u32,
    /// Coordenadas geográficas del usuario.
    pub(crate) coordenadas: Coordenadas,
    /// Lista de direcciones TCP del clúster coordinador.
    pub(crate) nodos_coordinador: Vec<String>,
    /// Dirección TCP del líder actual (descubierta dinámicamente).
    pub(crate) addr_lider_actual: Option<String>,
    /// Préstamo activo (si el usuario tiene una bicicleta alquilada).
    pub(crate) prestamo_activo: Option<PrestamoActivo>,
}

impl AppUsuario {
    /// Crea un nuevo `AppUsuario`.
    ///
    /// # Arguments
    /// - `usuario_id`: identificador único del usuario.
    /// - `nodos_coordinador`: direcciones TCP del clúster coordinador.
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
        }
    }
}

impl Actor for AppUsuario {
    type Context = Context<Self>;
}

/// Almacena la información del líder cuando el coordinador responde `InfoLider`.
impl Handler<InfoLider> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: InfoLider, _ctx: &mut Self::Context) {
        self.addr_lider_actual = Some(msg.addr_tcp_lider);
    }
}

/// Procesa la respuesta del coordinador con estaciones cercanas disponibles.
///
/// Pendiente: almacenar las estaciones para mostrarlas al usuario.
impl Handler<RespuestaDisponibilidadCercana> for AppUsuario {
    type Result = ();

    fn handle(&mut self, _msg: RespuestaDisponibilidadCercana, _ctx: &mut Self::Context) {
        // Guardar estaciones disponibles para mostrar al usuario
    }
}

/// Procesa el resultado de un alquiler o devolución.
///
/// Si es exitoso y contiene `bici_id`, registra el préstamo activo.
/// Si no, limpia el préstamo activo.
impl Handler<RespuestaOperacion> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: RespuestaOperacion, _ctx: &mut Self::Context) {
        if msg.exito {
            if let Some(bici_id) = msg.bici_id {
                self.prestamo_activo = Some(PrestamoActivo {
                    bici_id,
                    estacion_origen_id: 0,
                    addr_tcp_origen: String::new(),
                    timestamp_inicio: timestamp_secs(),
                    transaccion_id: msg.transaccion_id.unwrap_or_default(),
                });
            } else {
                self.prestamo_activo = None;
                warn!(
                    "{}",
                    AppUsuarioError::CampoAusente(
                        "RespuestaOperacion exitosa sin bici_id".into()
                    )
                );
            }
        } else {
            self.prestamo_activo = None;
        }
    }
}

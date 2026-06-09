use actix::{Actor, Context, Handler};
use common::{
    timestamp_secs, Coordenadas, InfoLider, PrestamoActivo, RespuestaDisponibilidadCercana,
    RespuestaOperacion,
};
use log::warn;

use crate::error::AppUsuarioError;

#[allow(dead_code)]
pub struct AppUsuario {
    pub(crate) usuario_id: u32,
    pub(crate) coordenadas: Coordenadas,
    pub(crate) nodos_coordinador: Vec<String>,
    pub(crate) addr_lider_actual: Option<String>,
    pub(crate) prestamo_activo: Option<PrestamoActivo>,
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
        }
    }
}

impl Actor for AppUsuario {
    type Context = Context<Self>;
}

/// Recibe del coordinador la información de quién es el líder.
impl Handler<InfoLider> for AppUsuario {
    type Result = ();

    fn handle(&mut self, msg: InfoLider, _ctx: &mut Self::Context) {
        self.addr_lider_actual = Some(msg.addr_tcp_lider);
    }
}

/// Recibe del coordinador la lista de estaciones cercanas con disponibilidad.
impl Handler<RespuestaDisponibilidadCercana> for AppUsuario {
    type Result = ();

    fn handle(&mut self, _msg: RespuestaDisponibilidadCercana, _ctx: &mut Self::Context) {
        // Guardar estaciones disponibles para mostrar al usuario
    }
}

/// Recibe de la estación el resultado de un alquiler o devolución.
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

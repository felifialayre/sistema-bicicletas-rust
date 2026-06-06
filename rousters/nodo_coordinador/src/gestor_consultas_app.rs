use actix::{Actor, Addr, Context, Message};
use common::Coordenadas;

use crate::gestor_registro::GestorRegistro;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarDisponibilidad {
    pub usuario_id: u32,
    pub coordenadas: Coordenadas,
    pub radio_km: f64,
}

pub struct GestorConsultasApp {
    pub(crate) addr_gestor_registro: Addr<GestorRegistro>,
}

impl GestorConsultasApp {
    pub fn new(addr_gestor_registro: Addr<GestorRegistro>) -> Self {
        Self {
            addr_gestor_registro,
        }
    }
}

impl Actor for GestorConsultasApp {
    type Context = Context<Self>;
}

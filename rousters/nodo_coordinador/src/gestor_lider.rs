use actix::{Actor, Addr, Context, Handler, Message};
use common::RolNodo;
use network::CommunicationHandler;
use std::collections::HashMap;

use crate::gestor_log::GestorLog;
use crate::gestor_registro::GestorRegistro;

#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarHeartbeats;

#[derive(Message)]
#[rtype(result = "()")]
pub struct DetenerHeartbeats;

#[allow(dead_code)]
pub struct GestorLider {
    pub(crate) id_propio: u32,
    pub(crate) rol: RolNodo,
    pub(crate) id_lider: u32,
    pub(crate) addr_lider: Option<String>,
    pub(crate) addr_replica: Option<String>,
    pub(crate) nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>,
    pub(crate) addr_gestor_log: Option<Addr<GestorLog>>,
    pub(crate) addr_gestor_registro: Option<Addr<GestorRegistro>>,
}

impl GestorLider {
    pub fn new(id_propio: u32) -> Self {
        Self {
            id_propio,
            rol: RolNodo::Normal,
            id_lider: id_propio,
            addr_lider: None,
            addr_replica: None,
            nodos_vecinos: HashMap::new(),
            addr_gestor_log: None,
            addr_gestor_registro: None,
        }
    }
}

impl Actor for GestorLider {
    type Context = Context<Self>;
}

impl Handler<IniciarHeartbeats> for GestorLider {
    type Result = ();

    fn handle(&mut self, _msg: IniciarHeartbeats, _ctx: &mut Self::Context) {
        log::info!("GestorLider {}: iniciando heartbeats", self.id_propio);
    }
}

impl Handler<DetenerHeartbeats> for GestorLider {
    type Result = ();

    fn handle(&mut self, _msg: DetenerHeartbeats, _ctx: &mut Self::Context) {
        log::info!("GestorLider {}: deteniendo heartbeats", self.id_propio);
    }
}

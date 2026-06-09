use actix::{Actor, Addr, Context};
use common::{CobroPendiente, OperacionPendiente};
use std::collections::VecDeque;

use crate::estacion::EstacionActor;

#[allow(dead_code)]
pub struct AdministradorRed {
    pub(crate) addr_estacion: Addr<EstacionActor>,
    pub(crate) addr_lider: Option<String>,
    pub(crate) addr_banco: String,
    pub(crate) cola_pendientes: VecDeque<OperacionPendiente>,
    pub(crate) cola_cobros: VecDeque<CobroPendiente>,
    pub(crate) conectado_coordinador: bool,
    pub(crate) conectado_banco: bool,
}

#[allow(dead_code)]
impl AdministradorRed {
    pub fn new(addr_estacion: Addr<EstacionActor>, addr_banco: String) -> Self {
        Self {
            addr_estacion,
            addr_lider: None,
            addr_banco,
            cola_pendientes: VecDeque::new(),
            cola_cobros: VecDeque::new(),
            conectado_coordinador: false,
            conectado_banco: false,
        }
    }
}

impl Actor for AdministradorRed {
    type Context = Context<Self>;
}

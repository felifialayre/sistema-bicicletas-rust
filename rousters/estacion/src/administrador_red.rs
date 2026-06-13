use actix::{Actor, Addr, Context, Handler, Message};
use common::{CobroPendiente, OperacionPendiente, EntradaLog, EstadoBici};
use std::collections::{VecDeque, HashMap};

use crate::estacion::EstacionActor;

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarRobo {
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub entrada: EntradaLog,
}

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

impl Handler<RegistrarRobo> for AdministradorRed {
    type Result = ();
 
    fn handle(&mut self, msg: RegistrarRobo, _ctx: &mut Self::Context) {
        // TODO (Store and Forward):
        // if self.conectado_coordinador {
        //     // pedir lock, liberar con entrada
        // } else {
        //     // persistir en disco y encolar en cola_pendientes
        // }
        //
        log::info!(
            "AdministradorRed: robo recibido para bici {} (op: {}). Pendiente de envío al coordinador.",
            msg.entrada.bici_id,
            msg.entrada.operacion_id,
        );
 
        self.cola_pendientes.push_back(OperacionPendiente {
            operacion_id: 0, // TODO: parsear desde msg.entrada.operacion_id
            nueva_entrada: msg.entrada,
            reintentos: 0,
        });
    }
}

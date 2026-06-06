use actix::{Actor, Context, Message};
use common::{EntradaLog, EstadoBici, LockHolder};
use std::collections::{HashMap, VecDeque};

use crate::persistencia::Persistencia;

#[derive(Message)]
#[rtype(result = "()")]
pub struct OtorgarLock {
    pub estacion_id: u32,
    pub operacion_id: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ProcesarLiberacion {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

pub struct GestorLog {
    pub(crate) log_operaciones: Vec<EntradaLog>,
    pub(crate) estado_bicicletas: HashMap<u32, EstadoBici>,
    pub(crate) lock_holder: Option<LockHolder>,
    pub(crate) cola_espera: VecDeque<(u32, String)>,
    pub(crate) persistencia: Persistencia,
}

impl GestorLog {
    pub fn new(persistencia: Persistencia) -> Self {
        Self {
            log_operaciones: Vec::new(),
            estado_bicicletas: HashMap::new(),
            lock_holder: None,
            cola_espera: VecDeque::new(),
            persistencia,
        }
    }
}

impl Actor for GestorLog {
    type Context = Context<Self>;
}

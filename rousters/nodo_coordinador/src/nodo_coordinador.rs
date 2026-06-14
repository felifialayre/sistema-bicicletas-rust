mod actor_impls;
mod logica_negocio;
mod message_handlers;

use actix::{Addr, Message};
use common::RolNodo;
use log::info;
use network::CommunicationHandler;
use std::collections::HashMap;

use crate::gestor_consultas_app::GestorConsultasApp;
use crate::gestor_lider::GestorLider;
use crate::gestor_log::GestorLog;
use crate::gestor_registro::GestorRegistro;

#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarEleccion;

#[derive(Message)]
#[rtype(result = "()")]
#[allow(dead_code)]
pub struct NotificarFalloNodo {
    pub nodo_id: u32,
}

pub struct NodoCoordinador {
    pub(crate) id: u32,
    pub(crate) bind_addr: String,
    #[allow(dead_code)]
    pub(crate) vecinos: Vec<(u32, String)>,
    pub(crate) nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>,

    pub(crate) rol: RolNodo,
    pub(crate) id_lider: Option<u32>,
    pub(crate) addr_lider: Option<String>,

    pub(crate) gestor_log: Option<Addr<GestorLog>>,
    pub(crate) gestor_registro: Option<Addr<GestorRegistro>>,
    pub(crate) gestor_consultas_app: Option<Addr<GestorConsultasApp>>,
    pub(crate) gestor_lider: Option<Addr<GestorLider>>,

    pub(crate) en_eleccion: bool,

    pub(crate) logs_recibidos_vecinos: HashMap<u32, Vec<common::EntradaLog>>,
    pub(crate) vecinos_pendientes_log: std::collections::HashSet<u32>,
}

impl NodoCoordinador {
    pub fn new(id: u32, bind_addr: String, vecinos: Vec<(u32, String)>) -> Self {
        Self {
            id,
            bind_addr,
            vecinos,
            nodos_vecinos: HashMap::new(),
            rol: RolNodo::Normal,
            id_lider: None,
            addr_lider: None,
            gestor_log: None,
            gestor_registro: None,
            gestor_consultas_app: None,
            gestor_lider: None,
            en_eleccion: false,
            logs_recibidos_vecinos: HashMap::new(),
            vecinos_pendientes_log: std::collections::HashSet::new(),
        }
    }

    pub fn set_sub_actores(
        &mut self,
        gestor_log: Addr<GestorLog>,
        gestor_registro: Addr<GestorRegistro>,
        gestor_consultas_app: Addr<GestorConsultasApp>,
        gestor_lider: Addr<GestorLider>,
    ) {
        self.gestor_log = Some(gestor_log);
        self.gestor_registro = Some(gestor_registro);
        self.gestor_consultas_app = Some(gestor_consultas_app);
        self.gestor_lider = Some(gestor_lider);
    }

    pub fn agregar_vecino(&mut self, nodo_id: u32, handler: Addr<CommunicationHandler>) {
        info!("NodoCoordinador {}: registrando vecino {}", self.id, nodo_id);
        self.nodos_vecinos.insert(nodo_id, handler);
    }
}

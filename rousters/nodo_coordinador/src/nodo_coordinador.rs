//! Actor principal del proceso `NodoCoordinador`.
//!
//! Actúa como **fachada** del clúster coordinador: recibe los mensajes
//! entrantes (por TCP o por mensajes internos de Actix) y los redirige
//! al sub-actor correspondiente (`GestorLog`, `GestorRegistro`,
//! `GestorConsultasApp`, `GestorLider`).

mod actor_impls;
mod logica_negocio;
mod message_handlers;

use actix::{Addr, Message};
use common::RolNodo;
use log::info;
use network::CommunicationHandler;
use std::collections::{HashMap, HashSet};

use crate::gestor_consultas_app::GestorConsultasApp;
use crate::gestor_lider::GestorLider;
use crate::gestor_log::GestorLog;
use crate::gestor_registro::GestorRegistro;

/// Mensaje interno para iniciar una elección Bully.
#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarEleccion;

/// Mensaje interno para notificar la caída de un nodo vecino.
#[derive(Message)]
#[rtype(result = "()")]
#[allow(dead_code)]
pub struct NotificarFalloNodo {
    pub nodo_id: u32,
}

/// Fachada del nodo coordinador.
///
/// Delega cada tipo de mensaje al sub-actor responsable:
/// - Lock del log → `GestorLog`
/// - Registro de estaciones → `GestorRegistro`
/// - Consultas de app → `GestorConsultasApp`
/// - Liderazgo y Bully → `GestorLider`
pub struct NodoCoordinador {
    /// Identificador único del nodo.
    pub(crate) id: u32,
    /// Dirección TCP donde escucha este nodo.
    pub(crate) bind_addr: String,
    /// Lista de vecinos (id, addr_tcp) conocida al arrancar.
    #[allow(dead_code)]
    pub(crate) vecinos: Vec<(u32, String)>,
    /// Mapa de vecinos con conexión TCP activa.
    pub(crate) nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>,
    /// Rol actual dentro del clúster.
    pub(crate) rol: RolNodo,
    /// ID del líder actual (si se conoce).
    pub(crate) id_lider: Option<u32>,
    /// Dirección TCP del líder actual.
    pub(crate) addr_lider: Option<String>,
    /// ID del nodo réplica designado por el líder (mayor ID vecino vivo).
    pub(crate) id_replica: Option<u32>,
    /// Dirección TCP del nodo réplica designado.
    pub(crate) addr_replica: Option<String>,
    /// Dirección del sub-actor `GestorLog`.
    pub(crate) gestor_log: Option<Addr<GestorLog>>,
    /// Dirección del sub-actor `GestorRegistro`.
    pub(crate) gestor_registro: Option<Addr<GestorRegistro>>,
    /// Dirección del sub-actor `GestorConsultasApp`.
    pub(crate) gestor_consultas_app: Option<Addr<GestorConsultasApp>>,
    /// Dirección del sub-actor `GestorLider`.
    pub(crate) gestor_lider: Option<Addr<GestorLider>>,
    /// Indica si el nodo está participando en una elección Bully.
    pub(crate) en_eleccion: bool,

    pub(crate) logs_recibidos_vecinos: HashMap<u32, Vec<common::EntradaLog>>,
    pub(crate) vecinos_pendientes_log: HashSet<u32>,
    /// Vecinos a los que se envió Eleccion y se espera Ok (Bully).
    pub(crate) esperando_oks: HashSet<u32>,
}

impl NodoCoordinador {
    /// Crea un nuevo `NodoCoordinador` sin sub-actores.
    ///
    /// # Arguments
    /// - `id`: identificador único del nodo.
    /// - `bind_addr`: dirección TCP de escucha.
    /// - `vecinos`: pares `(id, addr_tcp)` del resto del clúster.
    pub fn new(id: u32, bind_addr: String, vecinos: Vec<(u32, String)>) -> Self {
        // Pre-inicializar líder como el nodo con ID más alto del clúster.
        // El algoritmo Bully elegirá al mismo nodo, y así las consultas
        // "QuienEsLider" responden correctamente antes de que Bully termine.
        let max_id = match vecinos.iter().map(|(nid, _)| *nid).max() {
            Some(max) => std::cmp::max(id, max),
            None => id,
        };
        let max_addr = if max_id == id {
            bind_addr.clone()
        } else {
            match vecinos.iter().find(|(nid, _)| *nid == max_id) {
                Some((_, addr)) => addr.clone(),
                None => bind_addr.clone(),
            }
        };

        Self {
            id,
            bind_addr,
            vecinos,
            nodos_vecinos: HashMap::new(),
            rol: RolNodo::Normal,
            id_lider: Some(max_id),
            addr_lider: Some(max_addr),
            id_replica: None,
            addr_replica: None,
            gestor_log: None,
            gestor_registro: None,
            gestor_consultas_app: None,
            gestor_lider: None,
            en_eleccion: false,
            logs_recibidos_vecinos: HashMap::new(),
            vecinos_pendientes_log: HashSet::new(),
            esperando_oks: HashSet::new(),
        }
    }

    /// Configura los cuatro sub-actores después de crearlos.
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

    /// Registra un vecino con conexión TCP activa.
    pub fn agregar_vecino(&mut self, nodo_id: u32, handler: Addr<CommunicationHandler>) {
        info!("NodoCoordinador {}: registrando vecino {}", self.id, nodo_id);
        self.nodos_vecinos.insert(nodo_id, handler);
    }
}

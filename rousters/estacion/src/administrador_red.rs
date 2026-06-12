use actix::{Actor, Addr, Context};
use common::{CobroPendiente, OperacionPendiente};
use std::collections::VecDeque;

use crate::estacion::EstacionActor;

/// Actor interno de la estación que gestiona toda comunicación externa.
///
/// Implementa **Store and Forward**: persiste operaciones en disco y las
/// reenvía cuando la red se recupera. Es el único actor que pide y libera
/// locks del log global contra el líder del clúster coordinador.
///
/// Mantiene colas independientes para:
/// - Operaciones pendientes de loguear en el coordinador (`cola_pendientes`).
/// - Cobros pendientes de enviar al `ProcesadorPagos` (`cola_cobros`).
#[allow(dead_code)]
pub struct AdministradorRed {
    /// Dirección del `EstacionActor` para notificar resultados.
    pub(crate) addr_estacion: Addr<EstacionActor>,
    /// Dirección TCP del líder actual del clúster coordinador.
    pub(crate) addr_lider: Option<String>,
    /// Dirección TCP del `ProcesadorPagos`.
    pub(crate) addr_banco: String,
    /// Cola de operaciones pendientes de loguear en el coordinador.
    pub(crate) cola_pendientes: VecDeque<OperacionPendiente>,
    /// Cola de cobros pendientes de enviar al banco.
    pub(crate) cola_cobros: VecDeque<CobroPendiente>,
    /// Indica si hay conexión activa con el coordinador.
    pub(crate) conectado_coordinador: bool,
    /// Indica si hay conexión activa con el banco.
    pub(crate) conectado_banco: bool,
}

#[allow(dead_code)]
impl AdministradorRed {
    /// Crea un nuevo `AdministradorRed`.
    ///
    /// # Arguments
    /// - `addr_estacion`: dirección del `EstacionActor` para enviar resultados.
    /// - `addr_banco`: dirección TCP del `ProcesadorPagos`.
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

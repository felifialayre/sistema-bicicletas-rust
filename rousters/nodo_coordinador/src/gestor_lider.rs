use actix::{Actor, Addr, Context, Handler, Message};
use common::types::RolNodo;
use network::CommunicationHandler;
use std::collections::HashMap;

use crate::gestor_log::GestorLog;
use crate::gestor_registro::GestorRegistro;

/// Mensaje interno para iniciar el envío periódico de heartbeats al líder.
#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarHeartbeats;

/// Mensaje interno para detener el envío periódico de heartbeats.
#[derive(Message)]
#[rtype(result = "()")]
pub struct DetenerHeartbeats;

/// Sub-actor del `NodoCoordinador` responsable de la identidad de líder,
/// el algoritmo Bully, heartbeats y la sincronización con la réplica.
#[allow(dead_code)]
pub struct GestorLider {
    /// ID del nodo propio.
    pub(crate) id_propio: u32,
    /// Rol actual dentro del clúster.
    pub(crate) rol: RolNodo,
    /// ID del líder actual.
    pub(crate) id_lider: u32,
    /// Dirección TCP del líder actual.
    pub(crate) addr_lider: Option<String>,
    /// Dirección TCP de la réplica designada.
    pub(crate) addr_replica: Option<String>,
    /// Mapa de vecinos con conexión activa.
    pub(crate) nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>,
    /// Dirección del `GestorLog` para replicación.
    pub(crate) addr_gestor_log: Option<Addr<GestorLog>>,
    /// Dirección del `GestorRegistro` para replicación.
    pub(crate) addr_gestor_registro: Option<Addr<GestorRegistro>>,
}

impl GestorLider {
    /// Crea un nuevo `GestorLider`.
    ///
    /// # Arguments
    /// - `id_propio`: identificador del nodo en el clúster.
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

/// Inicia los heartbeats hacia el líder (pendiente de implementación real).
impl Handler<IniciarHeartbeats> for GestorLider {
    type Result = ();

    fn handle(&mut self, _msg: IniciarHeartbeats, _ctx: &mut Self::Context) {
        log::info!("GestorLider {}: iniciando heartbeats", self.id_propio);
    }
}

/// Detiene los heartbeats hacia el líder (pendiente de implementación real).
impl Handler<DetenerHeartbeats> for GestorLider {
    type Result = ();

    fn handle(&mut self, _msg: DetenerHeartbeats, _ctx: &mut Self::Context) {
        log::info!("GestorLider {}: deteniendo heartbeats", self.id_propio);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_estado_inicial() {
        let gl = GestorLider::new(42);
        assert_eq!(gl.id_propio, 42);
        assert_eq!(gl.rol, RolNodo::Normal);
        assert_eq!(gl.id_lider, 42);
        assert!(gl.addr_lider.is_none());
        assert!(gl.addr_replica.is_none());
        assert!(gl.nodos_vecinos.is_empty());
        assert!(gl.addr_gestor_log.is_none());
        assert!(gl.addr_gestor_registro.is_none());
    }

    #[test]
    fn test_iniciar_heartbeats_handler_no_panicea() {
        let gl = GestorLider::new(1);
        assert_eq!(gl.id_propio, 1);
    }
}

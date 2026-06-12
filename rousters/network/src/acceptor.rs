use actix::{Actor, Addr, Context};

use crate::communication_handler::CommunicationHandler;

/// Actor encargado de escuchar en una dirección TCP y aceptar conexiones entrantes.
///
/// Cada conexión aceptada se delega a un [`CommunicationHandler`] para su
/// procesamiento bidireccional.
pub struct Acceptor {
    #[allow(dead_code)]
    bind_addr: String,
    #[allow(dead_code)]
    target: Addr<CommunicationHandler>,
}

impl Acceptor {
    /// Crea un nuevo `Acceptor`.
    ///
    /// # Arguments
    /// - `bind_addr`: dirección TCP en la que escuchar (ej. `127.0.0.1:9000`).
    /// - `target`: dirección del `CommunicationHandler` que procesará las conexiones.
    pub fn new(bind_addr: String, target: Addr<CommunicationHandler>) -> Self {
        Self { bind_addr, target }
    }
}

impl Actor for Acceptor {
    type Context = Context<Self>;
}

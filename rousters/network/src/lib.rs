//! Abstracción de comunicación TCP entre procesos del sistema.
//!
//! Define los actores [`Acceptor`] (bind/accept de conexiones entrantes) y
//! [`CommunicationHandler`] (manejo bidireccional de una conexión TCP).
//! Los mensajes definidos aquí son la interfaz entre el crate `network` y
//! los actores de dominio (`EstacionActor`, `NodoCoordinador`, etc.).

pub mod acceptor;
pub mod communication_handler;
pub mod connector;

pub use acceptor::Acceptor;
pub use connector::conectar;
pub use communication_handler::{
    CommunicationHandler, ActorConnected, EnviarMensaje, ErrorConexion, MensajeRecibido,
};

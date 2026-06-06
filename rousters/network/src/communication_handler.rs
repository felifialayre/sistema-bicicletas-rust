use actix::{Actor, Addr, Context, Message};
use common::ActorType;

/// Generic message received over TCP.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MensajeRecibido {
    pub handler: Addr<CommunicationHandler>,
    pub tipo_mensaje: String,
    pub contenido: String,
}

/// A new connection has been established with another actor.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActorConnected {
    pub handler: Addr<CommunicationHandler>,
    pub actor_type: ActorType,
    pub actor_id: u32,
}

/// A connection error occurred.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ErrorConexion {
    pub handler: Addr<CommunicationHandler>,
    pub error: String,
}

/// Send a serialized message over a TCP connection.
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarMensaje {
    pub tipo: String,
    pub contenido: String,
    pub destino: String,
}

/// Bidirectional TCP actor that wraps a single connection.
pub struct CommunicationHandler;

impl Default for CommunicationHandler {
    fn default() -> Self {
        Self
    }
}

impl Actor for CommunicationHandler {
    type Context = Context<Self>;
}

use actix::{Actor, Addr, Context, Message};
use common::ActorType;

/// Mensaje genérico recibido por TCP, ya deserializado.
///
/// Los actores de dominio (`EstacionActor`, `NodoCoordinador`) procesan
/// este mensaje para despachar la acción correspondiente según `tipo_mensaje`.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MensajeRecibido {
    pub handler: Addr<CommunicationHandler>,
    pub tipo_mensaje: String,
    pub contenido: String,
}

/// Notifica que se estableció una nueva conexión con un actor remoto.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActorConnected {
    pub handler: Addr<CommunicationHandler>,
    pub actor_type: ActorType,
    pub actor_id: u32,
}

/// Notifica un error en la conexión TCP.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ErrorConexion {
    pub handler: Addr<CommunicationHandler>,
    pub error: String,
}

/// Solicitud para enviar un mensaje serializado a través de una conexión TCP.
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarMensaje {
    pub tipo: String,
    pub contenido: String,
    pub destino: String,
}

 /// Actor que envuelve una conexión TCP bidireccional.
///
/// Recibe mensajes serializados del otro extremo y los reenvía como
/// [`MensajeRecibido`] al actor de dominio correspondiente.
/// También recibe [`EnviarMensaje`] para escribir en el socket.
pub struct CommunicationHandler;

impl Default for CommunicationHandler {
    fn default() -> Self {
        Self
    }
}

impl Actor for CommunicationHandler {
    type Context = Context<Self>;
}

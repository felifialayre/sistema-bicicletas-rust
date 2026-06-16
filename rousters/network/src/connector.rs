use actix::{Addr, Recipient};
use tokio::net::TcpStream;

use crate::communication_handler::CommunicationHandler;
use crate::{ErrorConexion, MensajeRecibido};

/// Conexión saliente: el lado cliente, es la puerta de entrada al `Acceptor`.
///
/// Intenta conectarse a la dirección `addr` (`IP:puerto`) de un peer que ya está escuchando,
/// y con el stream resultante crea su `CommunicationHandler`, cableado
/// al `destino` que va a recibir los `MensajeRecibido` entrantes.
///
/// Devuelve la `Addr` del cartero para poder mandarle `EnviarMensaje`.
///
/// # Errors
///
/// Devuelve el `io::Error` de `TcpStream::connect` si el peer no está levantado
/// o rechaza la conexión, para que el invocador decida si reintentar.
pub async fn conectar(
    addr: &str,
    destino: Recipient<MensajeRecibido>,
    notificar_error: Recipient<ErrorConexion>,
) -> std::io::Result<Addr<CommunicationHandler>> {
    let stream = TcpStream::connect(addr).await?;
    Ok(CommunicationHandler::nuevo(
        stream,
        destino,
        notificar_error,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Acceptor, EnviarMensaje};
    use actix::{Actor, Context, Handler};
    use std::time::Duration;
    const REINTENTOS_CONEXION: u32 = 40;
    const RETRASO_RECONEXION_MS: u64 = 25;
    const TIMEOUT_TEST_S: u64 = 2;
    use tokio::sync::mpsc;

    /// Sonda de prueba: reenvía `(tipo, contenido)` de cada `MensajeRecibido` por un canal.
    struct Sonda {
        tx: mpsc::UnboundedSender<(String, String)>,
    }

    impl Actor for Sonda {
        type Context = Context<Self>;
    }

    impl Handler<MensajeRecibido> for Sonda {
        type Result = ();
        fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
            let _ = self.tx.send((msg.tipo_mensaje, msg.contenido));
        }
    }

    impl Handler<ErrorConexion> for Sonda {
        type Result = ();
        fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
    }

    /// Reserva un puerto efímero libre y lo devuelve como `"127.0.0.1:PUERTO"`.
    fn puerto_libre() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("127.0.0.1:{}", l.local_addr().unwrap().port())
    }

    /// Conecta reintentando, porque el `Acceptor` bindea de forma asíncrona en `started()`
    /// y el `connect` puede adelantarse al `bind`.
    async fn conectar_con_reintento(
        addr: &str,
        destino: Recipient<MensajeRecibido>,
        notificar_error: Recipient<ErrorConexion>,
    ) -> Addr<CommunicationHandler> {
        for _ in 0..REINTENTOS_CONEXION {
            if let Ok(handler) = conectar(addr, destino.clone(), notificar_error.clone()).await {
                return handler;
            }
            tokio::time::sleep(Duration::from_millis(RETRASO_RECONEXION_MS)).await;
        }
        panic!("no pude conectar a {addr}");
    }

    /// Camino saliente de punta a punta: me conecto a un `Acceptor` y lo que escribo
    /// por el cartero resultante llega a la `Sonda` del lado servidor.
    #[actix_rt::test]
    async fn conecta_y_envia_mensaje() {
        let addr = puerto_libre();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sonda = Sonda { tx }.start();
        let _acceptor =
            Acceptor::new(addr.clone(), sonda.clone().recipient(), sonda.recipient()).start();

        let (tx_cliente, _rx_cliente) = mpsc::unbounded_channel();
        let sonda_cliente = Sonda { tx: tx_cliente }.start();
        let handler = conectar_con_reintento(
            &addr,
            sonda_cliente.clone().recipient(),
            sonda_cliente.recipient(),
        )
        .await;

        handler.do_send(EnviarMensaje {
            tipo: "saludo".into(),
            contenido: "hola".into(),
            destino: String::new(),
        });

        let recibido = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx.recv())
            .await
            .expect("timeout esperando el mensaje")
            .expect("canal cerrado");

        assert_eq!(recibido, ("saludo".to_string(), "hola".to_string()));
    }

    /// Conectar a una dirección donde nadie escucha devuelve `Err`, no panic.
    #[actix_rt::test]
    async fn conectar_a_nadie_falla() {
        let addr = puerto_libre(); // libre, pero sin Acceptor escuchando
        let (tx, _rx) = mpsc::unbounded_channel();
        let sonda = Sonda { tx }.start();

        let resultado = conectar(&addr, sonda.clone().recipient(), sonda.recipient()).await;

        assert!(resultado.is_err());
    }
}

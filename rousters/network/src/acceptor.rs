use crate::communication_handler::CommunicationHandler;
use crate::{ErrorConexion, MensajeRecibido};
use actix::{Actor, Context, Recipient};
use tokio::net::TcpListener;

/// Actor encargado de escuchar en una dirección TCP y aceptar conexiones entrantes.
///
/// Cada conexión aceptada se delega a un [`CommunicationHandler`] para su
/// procesamiento bidireccional.
pub struct Acceptor {
    /// Dirección TCP donde escuchar conexiones entrantes.
    #[allow(dead_code)]
    bind_addr: String,
    /// Destino al que reenviar los mensajes recibidos de cada conexión.
    #[allow(dead_code)]
    invocador: Recipient<MensajeRecibido>,
    /// Destino para notificar errores de conexión.
    #[allow(dead_code)]
    notificar_error: Recipient<ErrorConexion>,
}

impl Acceptor {
    /// Crea un nuevo `Acceptor`.
    ///
    /// # Arguments
    /// - `bind_addr`: dirección TCP a la que bindearse (ej: `"0.0.0.0:8080"`).
    /// - `dir_invocador`: destinatario de los mensajes recibidos.
    /// - `notificar_error`: destinatario de los errores de conexión.
    #[must_use]
    pub const fn new(
        bind_addr: String,
        dir_invocador: Recipient<MensajeRecibido>,
        notificar_error: Recipient<ErrorConexion>,
    ) -> Self {
        Self {
            bind_addr,
            invocador: dir_invocador,
            notificar_error,
        }
    }
}

impl Actor for Acceptor {
    type Context = Context<Self>;

    /// Punto de entrada del actor. Bindea el `TcpListener` y entra en un loop
    /// de aceptación, creando un `CommunicationHandler` por cada conexión entrante.
    fn started(&mut self, _ctx: &mut Self::Context) {
        let local_addr = self.bind_addr.clone();
        let dir_invocador = self.invocador.clone();
        let notificar_error = self.notificar_error.clone();

        actix::spawn(async move {
            match TcpListener::bind(&local_addr).await {
                Err(e) => {
                    log::error!("[Acceptor] Error binding:  {e}");
                }
                Ok(l) => {
                    loop {
                        // loop de aceptación
                        match l.accept().await {
                            Ok((socket, new_addr)) => {
                                log::info!("[Acceptor] Accepted new connection from {new_addr}");
                                CommunicationHandler::nuevo(
                                    socket,
                                    dir_invocador.clone(),
                                    notificar_error.clone(),
                                );
                            }
                            Err(e) => {
                                log::error!("[Acceptor] Error accepting connection: {e}");
                            }
                        }
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use crate::{Acceptor, ErrorConexion, MensajeRecibido};
    use actix::{Actor, Context, Handler};
    use std::time::Duration;
    const REINTENTOS_CONEXION: u32 = 40;
    const RETRASO_RECONEXION_MS: u64 = 25;
    const TIMEOUT_TEST_S: u64 = 2;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;
    use tokio::sync::mpsc;

    /// Sonda de prueba: reenvía `(tipo, contenido)` de cada `MensajeRecibido` por un canal,
    /// para que el test pueda esperar y comparar lo que llegó.
    struct Sonda {
        tx: mpsc::UnboundedSender<(String, String)>,
    }

    impl Actor for Sonda {
        type Context = Context<Self>;
    }

    /// Reenvía cada `MensajeRecibido` por el canal de test.
    impl Handler<MensajeRecibido> for Sonda {
        type Result = ();
        fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
            let _ = self.tx.send((msg.tipo_mensaje, msg.contenido));
        }
    }

    /// Ignora errores de conexión durante los tests.
    impl Handler<ErrorConexion> for Sonda {
        type Result = ();
        fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
    }

    /// Reserva un puerto efímero libre y lo devuelve como `"127.0.0.1:PUERTO"`.
    fn puerto_libre() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("127.0.0.1:{}", l.local_addr().unwrap().port())
    }

    /// Conecta reintentando, porque el Acceptor bindea de forma asíncrona en `started()`
    /// y el `connect` puede adelantarse al `bind`.
    async fn conectar(addr: &str) -> TcpStream {
        for _ in 0..REINTENTOS_CONEXION {
            if let Ok(s) = TcpStream::connect(addr).await {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(RETRASO_RECONEXION_MS)).await;
        }
        panic!("no pude conectar a {addr}");
    }

    /// Una conexión entrante: el mensaje que escribe el cliente llega al `destino`.
    #[actix_rt::test]
    async fn acepta_conexion_y_reenvia_mensaje() {
        let addr = puerto_libre();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sonda = Sonda { tx }.start();
        let _acceptor =
            Acceptor::new(addr.clone(), sonda.clone().recipient(), sonda.recipient()).start();

        let mut stream = conectar(&addr).await;
        stream.write_all(b"saludo\thola\n").await.unwrap();

        let recibido = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx.recv())
            .await
            .expect("timeout esperando el mensaje")
            .expect("canal cerrado");

        assert_eq!(recibido, ("saludo".to_string(), "hola".to_string()));
    }

    /// El loop sigue aceptando: dos conexiones distintas llegan ambas al `destino`.
    #[actix_rt::test]
    async fn acepta_varias_conexiones() {
        let addr = puerto_libre();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sonda = Sonda { tx }.start();
        let _acceptor =
            Acceptor::new(addr.clone(), sonda.clone().recipient(), sonda.recipient()).start();

        let mut c1 = conectar(&addr).await;
        c1.write_all(b"uno\tA\n").await.unwrap();
        let mut c2 = conectar(&addr).await;
        c2.write_all(b"dos\tB\n").await.unwrap();

        let mut recibidos = Vec::new();
        for _ in 0..2 {
            let m = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx.recv())
                .await
                .expect("timeout esperando un mensaje")
                .expect("canal cerrado");
            recibidos.push(m);
        }
        recibidos.sort();

        assert_eq!(
            recibidos,
            vec![
                ("dos".to_string(), "B".to_string()),
                ("uno".to_string(), "A".to_string()),
            ]
        );
    }
}

use actix::{Actor, ActorContext, Addr, AsyncContext, Context, Handler, Message, Recipient};
use common::messages::ActorType;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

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

#[derive(Message)]
#[rtype(result = "()")]
struct LineaEntrante(String);

/// Aviso interno de que la conexión se perdió (peer cerró o error de IO).
/// Lo emiten las tareas de lectura/escritura hacia el propio actor, que es
/// quien tiene su `Addr` y puede armar el `ErrorConexion` para el dueño.
#[derive(Message)]
#[rtype(result = "()")]
struct ConexionPerdida(String);

/// Actor TCP bidireccional que envuelve **una** conexión con un peer.
///
/// Traduce entre el mundo de actix  y la red (bytes).
/// Solo mueve `String` con el framing `tipo\tcontenido\n`.
pub struct CommunicationHandler {
    tx: mpsc::UnboundedSender<String>,
    destino: Recipient<MensajeRecibido>,
    notificar_error: Recipient<ErrorConexion>,
    /// evita avisar dos veces si fallan lectura y escritura casi a la vez.
    caida_notificada: bool,
}

impl CommunicationHandler {
    /// Crea el actor a partir de un `TcpStream` ya conectado y arranca los loops
    /// de lectura y escritura. Devuelve la `Addr` para poder mandarle `EnviarMensaje`.
    ///
    /// `destino` recibe los `MensajeRecibido` entrantes; `notificar_error` recibe un
    /// `ErrorConexion` si la conexión se cae.
    pub fn nuevo(
        stream: TcpStream,
        destino: Recipient<MensajeRecibido>,
        notificar_error: Recipient<ErrorConexion>,
    ) -> Addr<Self> {
        let (read_half, write_half) = stream.into_split();
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        Self::create(|ctx| {
            let self_addr = ctx.address();

            // tarea escritora, dueña del write half
            let addr_escritura = self_addr.clone();
            actix::spawn(async move {
                let mut w = write_half;
                while let Some(linea) = rx.recv().await {
                    if w.write_all(linea.as_bytes()).await.is_err() {
                        addr_escritura
                            .do_send(ConexionPerdida("error de escritura en el socket".into()));
                        break;
                    }
                }
            });

            // loop de lectura
            actix::spawn(async move {
                let mut lineas = BufReader::new(read_half).lines();
                while let Ok(Some(linea)) = lineas.next_line().await {
                    self_addr.do_send(LineaEntrante(linea));
                }
                self_addr.do_send(ConexionPerdida("el peer cerró la conexión".into()));
            });

            Self {
                tx,
                destino,
                notificar_error,
                caida_notificada: false,
            }
        })
    }
}

impl Actor for CommunicationHandler {
    type Context = Context<Self>;
}

/// Parsea una línea TCP entrante y la reenvía como `MensajeRecibido` al destino.
impl Handler<LineaEntrante> for CommunicationHandler {
    type Result = ();

    fn handle(&mut self, msg: LineaEntrante, ctx: &mut Self::Context) {
        let Some((tipo, contenido)) = msg.0.split_once('\t') else {
            log::warn!("línea mal formada (sin '\t'): {:?}", msg.0);
            return;
        };

        self.destino.do_send(MensajeRecibido {
            handler: ctx.address(),
            tipo_mensaje: tipo.to_string(),
            contenido: contenido.to_string(),
        });
    }
}

/// Notifica al destino que la conexión TCP se perdió y detiene el actor.
impl Handler<ConexionPerdida> for CommunicationHandler {
    type Result = ();

    fn handle(&mut self, msg: ConexionPerdida, ctx: &mut Self::Context) {
        // Lectura y escritura pueden caerse casi a la vez; avisamos una sola vez.
        if self.caida_notificada {
            return;
        }
        self.caida_notificada = true;

        self.notificar_error.do_send(ErrorConexion {
            handler: ctx.address(),
            error: msg.0,
        });
        ctx.stop();
    }
}

/// Serializa y envía un mensaje por la conexión TCP.
impl Handler<EnviarMensaje> for CommunicationHandler {
    type Result = ();

    fn handle(&mut self, msg: EnviarMensaje, _ctx: &mut Self::Context) {
        let _ = self.tx.send(format!("{}\t{}\n", msg.tipo, msg.contenido));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;
    use std::time::Duration;
    const TIMEOUT_TEST_S: u64 = 2;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    /// Actor de prueba: al recibir un `MensajeRecibido`, avisa `(tipo, contenido)`
    /// por un canal `oneshot` para que el test pueda esperarlo y compararlo.
    struct Sonda {
        tx: Option<oneshot::Sender<(String, String)>>,
    }

    impl Actor for Sonda {
        type Context = Context<Self>;
    }

    impl Handler<MensajeRecibido> for Sonda {
        type Result = ();

        fn handle(&mut self, msg: MensajeRecibido, _ctx: &mut Self::Context) {
            if let Some(tx) = self.tx.take() {
                let _ = tx.send((msg.tipo_mensaje, msg.contenido));
            }
        }
    }

    impl Handler<ErrorConexion> for Sonda {
        type Result = ();
        fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
    }

    /// Sonda que captura el motivo del `ErrorConexion` por un `oneshot`.
    struct SondaError {
        tx: Option<oneshot::Sender<String>>,
    }

    impl Actor for SondaError {
        type Context = Context<Self>;
    }

    impl Handler<ErrorConexion> for SondaError {
        type Result = ();
        fn handle(&mut self, msg: ErrorConexion, _ctx: &mut Self::Context) {
            if let Some(tx) = self.tx.take() {
                let _ = tx.send(msg.error);
            }
        }
    }

    /// Abre conexión TCP local y devuelve sus dos puntas (cliente, servidor).
    async fn par_de_streams() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (cliente, servidor) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (cliente.unwrap(), servidor.unwrap().0)
    }

    /// Lo que el cliente escribe debe llegar al destino del handler servidor.
    #[actix_rt::test]
    async fn cruza_un_mensaje_por_tcp() {
        let (stream_cliente, stream_servidor) = par_de_streams().await;

        let (tx, rx) = oneshot::channel();
        let sonda = Sonda { tx: Some(tx) }.start();

        // El handler servidor reenvía lo que llega a la sonda. El cliente solo escribe.
        let _handler_servidor = CommunicationHandler::nuevo(
            stream_servidor,
            sonda.clone().recipient(),
            sonda.clone().recipient(),
        );
        let handler_cliente = CommunicationHandler::nuevo(
            stream_cliente,
            sonda.clone().recipient(),
            sonda.recipient(),
        );

        handler_cliente.do_send(EnviarMensaje {
            tipo: "saludo".into(),
            contenido: "hola".into(),
            destino: String::new(),
        });

        let recibido = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx)
            .await
            .expect("timeout esperando el mensaje")
            .expect("la sonda no recibió nada");

        assert_eq!(recibido, ("saludo".to_string(), "hola".to_string()));
    }

    /// El `contenido` (que puede ser JSON) debe llegar entero, sin que el framing
    /// por '\t' lo parta de más.
    #[actix_rt::test]
    async fn preserva_contenido_json() {
        let (stream_cliente, stream_servidor) = par_de_streams().await;

        let (tx, rx) = oneshot::channel();
        let sonda = Sonda { tx: Some(tx) }.start();

        let _handler_servidor = CommunicationHandler::nuevo(
            stream_servidor,
            sonda.clone().recipient(),
            sonda.clone().recipient(),
        );
        let handler_cliente = CommunicationHandler::nuevo(
            stream_cliente,
            sonda.clone().recipient(),
            sonda.recipient(),
        );

        let json = r#"{"id_nodo":3,"addr":"127.0.0.1:9000"}"#;
        handler_cliente.do_send(EnviarMensaje {
            tipo: "Eleccion".into(),
            contenido: json.into(),
            destino: String::new(),
        });

        let (tipo, contenido) = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx)
            .await
            .expect("timeout esperando el mensaje")
            .expect("la sonda no recibió nada");

        assert_eq!(tipo, "Eleccion");
        assert_eq!(contenido, json);
    }

    /// Si el peer cierra la conexión, el dueño recibe un `ErrorConexion`.
    /// (camino EOF en el loop de lectura — la señal de caída que usa el Bully).
    #[actix_rt::test]
    async fn avisa_error_al_caer_la_conexion() {
        let (stream_cliente, stream_servidor) = par_de_streams().await;

        // El destino de `MensajeRecibido` no importa acá; lo que probamos es `notificar_error`.
        let (tx_msg, _rx_msg) = oneshot::channel();
        let sonda_msg = Sonda { tx: Some(tx_msg) }.start();

        let (tx_err, rx_err) = oneshot::channel();
        let sonda_err = SondaError { tx: Some(tx_err) }.start();

        let _handler_servidor = CommunicationHandler::nuevo(
            stream_servidor,
            sonda_msg.recipient(),
            sonda_err.recipient(),
        );

        // El cliente cierra: el `drop` provoca EOF en el lado servidor.
        drop(stream_cliente);

        let motivo = tokio::time::timeout(Duration::from_secs(TIMEOUT_TEST_S), rx_err)
            .await
            .expect("timeout esperando el ErrorConexion")
            .expect("la sonda no recibió el error");

        assert_eq!(motivo, "el peer cerró la conexión");
    }
}

use actix::{Actor, Context, Handler, MessageResult, Running};
use common::{
    ConfirmarDevolucion, ConsultarEstado, NuevaEstacionVecina, ResultadoOperacionLog,
    SlotLiberado, SlotListo, SolicitarAlquiler, SolicitarDevolucion, VecinasExistentes,
};
use network::{ActorConnected, ErrorConexion, MensajeRecibido};

use super::EstacionActor;

impl Actor for EstacionActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        Running::Stop
    }
}

// ── TCP dispatch ─────────────────────────────────────────────

/// Despacha un mensaje recibido por TCP hacia el handler correspondiente.
impl Handler<MensajeRecibido> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MensajeRecibido, _ctx: &mut Self::Context) {}
}

/// Notifica que se estableció una conexión con otro actor remoto.
impl Handler<ActorConnected> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: ActorConnected, _ctx: &mut Self::Context) {}
}

/// Maneja un error de conexión TCP.
impl Handler<ErrorConexion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
}

// ── Slots ───────────────────────────────────────────────────

/// Notifica que un slot fue ocupado por una bicicleta detectada.
impl Handler<SlotListo> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: SlotListo, _ctx: &mut Self::Context) {}
}

/// Notifica que un slot fue liberado exitosamente.
impl Handler<SlotLiberado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: SlotLiberado, _ctx: &mut Self::Context) {}
}

// ── Mensajes de dominio ─────────────────────────────────────

/// Procesa una solicitud de alquiler de un usuario.
impl Handler<SolicitarAlquiler> for EstacionActor {
    type Result = MessageResult<SolicitarAlquiler>;

    fn handle(
        &mut self,
        msg: SolicitarAlquiler,
        _ctx: &mut Self::Context,
    ) -> MessageResult<SolicitarAlquiler> {
        MessageResult(self.procesar_alquiler(msg.usuario_id, msg.slot_id))
    }
}

/// Procesa una solicitud de devolución de un usuario.
impl Handler<SolicitarDevolucion> for EstacionActor {
    type Result = MessageResult<SolicitarDevolucion>;

    fn handle(
        &mut self,
        msg: SolicitarDevolucion,
        _ctx: &mut Self::Context,
    ) -> MessageResult<SolicitarDevolucion> {
        MessageResult(self.procesar_devolucion(msg.usuario_id, msg.bici_id, msg.slot_id))
    }
}

/// Recibe confirmación de que una bici fue devuelta en otra estación.
impl Handler<ConfirmarDevolucion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ConfirmarDevolucion, _ctx: &mut Self::Context) {
        self.handle_confirmar_devolucion(
            msg.bici_id,
            msg.estacion_destino_id,
            msg.timestamp_devolucion,
            msg.monto_final,
        );
    }
}

/// Responde a una consulta de estado del líder.
impl Handler<ConsultarEstado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ConsultarEstado, _ctx: &mut Self::Context) {
        self.handle_consultar_estado(msg.consulta_id);
    }
}

/// Recibe notificación de una nueva estación vecina.
impl Handler<NuevaEstacionVecina> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: NuevaEstacionVecina, _ctx: &mut Self::Context) {}
}

/// Recibe la lista de vecinas existentes al registrarse.
impl Handler<VecinasExistentes> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: VecinasExistentes, _ctx: &mut Self::Context) {}
}

/// Procesa el resultado de una operación sobre el log
/// (informado por `AdministradorRed`).
impl Handler<ResultadoOperacionLog> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ResultadoOperacionLog, _ctx: &mut Self::Context) {
        self.handle_resultado_operacion_log(msg.operacion_id, msg.exito);
    }
}

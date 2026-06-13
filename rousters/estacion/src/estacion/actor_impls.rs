use actix::{Actor, Context, Handler, MessageResult, Running, AsyncContext};
use common::{
    ConfirmarDevolucion, ConsultarEstado, NuevaEstacionVecina, ResultadoOperacionLog,
    SlotLiberado, SlotListo, SolicitarAlquiler, SolicitarDevolucion, VecinasExistentes,
};
use network::{ActorConnected, ErrorConexion, MensajeRecibido};
use std::time::Duration;

use super::EstacionActor;

const INTERVALO_VERIFICACION_ROBOS: Duration = Duration::from_secs(600);


impl Actor for EstacionActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        _ctx.run_interval(INTERVALO_VERIFICACION_ROBOS, |actor, _ctx| {
            actor.verificar_robos();
        });
    }

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        Running::Stop
    }
}

// ── TCP dispatch ─────────────────────────────────────────────

impl Handler<MensajeRecibido> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MensajeRecibido, _ctx: &mut Self::Context) {}
}

impl Handler<ActorConnected> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: ActorConnected, _ctx: &mut Self::Context) {}
}

impl Handler<ErrorConexion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
}

// ── Slots ───────────────────────────────────────────────────

impl Handler<SlotListo> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: SlotListo, _ctx: &mut Self::Context) {}
}

impl Handler<SlotLiberado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: SlotLiberado, _ctx: &mut Self::Context) {}
}

// ── Mensajes de dominio ─────────────────────────────────────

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

impl Handler<ConsultarEstado> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ConsultarEstado, _ctx: &mut Self::Context) {
        self.handle_consultar_estado(msg.consulta_id);
    }
}

impl Handler<NuevaEstacionVecina> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: NuevaEstacionVecina, _ctx: &mut Self::Context) {}
}

impl Handler<VecinasExistentes> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: VecinasExistentes, _ctx: &mut Self::Context) {}
}

impl Handler<ResultadoOperacionLog> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: ResultadoOperacionLog, _ctx: &mut Self::Context) {
        self.handle_resultado_operacion_log(msg.operacion_id, msg.exito);
    }
}

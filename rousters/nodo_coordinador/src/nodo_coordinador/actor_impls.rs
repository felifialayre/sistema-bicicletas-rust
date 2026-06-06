use actix::{Actor, Context, Handler, MessageResult, Running};
use common::{
    Coordinador, ConsultarDisponibilidadCercana, Eleccion, LiberarLockLog,
    LogCompleto, NotificarEstadoEstacion, OkBully, PedirLockLog, PedirLogCompleto, QuienEsLider,
    RegistrarEstacion,
};
use network::{ActorConnected, ErrorConexion, MensajeRecibido};

use super::{IniciarEleccion, NotificarFalloNodo, NodoCoordinador};

impl Actor for NodoCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}

    fn stopping(&mut self, _ctx: &mut Self::Context) -> Running {
        Running::Stop
    }
}

// ── TCP dispatch ─────────────────────────────────────────────

impl Handler<MensajeRecibido> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: MensajeRecibido, _ctx: &mut Self::Context) {}
}

impl Handler<ActorConnected> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: ActorConnected, _ctx: &mut Self::Context) {
        self.agregar_vecino(msg.actor_id, msg.handler);
    }
}

impl Handler<ErrorConexion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: ErrorConexion, _ctx: &mut Self::Context) {}
}

// ── Internos ────────────────────────────────────────────────

impl Handler<IniciarEleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: IniciarEleccion, _ctx: &mut Self::Context) {
        self.iniciar_eleccion();
    }
}

impl Handler<NotificarFalloNodo> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: NotificarFalloNodo, _ctx: &mut Self::Context) {}
}

// ── Bully ───────────────────────────────────────────────────

impl Handler<Eleccion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: Eleccion, _ctx: &mut Self::Context) {
        self.handle_eleccion(msg.id_nodo);
    }
}

impl Handler<OkBully> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, _msg: OkBully, _ctx: &mut Self::Context) {
        self.handle_ok_bully();
    }
}

impl Handler<Coordinador> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: Coordinador, _ctx: &mut Self::Context) {
        self.handle_coordinador(msg.id_lider, msg.addr_tcp);
    }
}

impl Handler<QuienEsLider> for NodoCoordinador {
    type Result = MessageResult<QuienEsLider>;

    fn handle(&mut self, _msg: QuienEsLider, _ctx: &mut Self::Context) -> MessageResult<QuienEsLider> {
        MessageResult(self.handle_quien_es_lider())
    }
}

// ── Lock distribuido ────────────────────────────────────────

impl Handler<PedirLockLog> for NodoCoordinador {
    type Result = MessageResult<PedirLockLog>;

    fn handle(
        &mut self,
        msg: PedirLockLog,
        _ctx: &mut Self::Context,
    ) -> MessageResult<PedirLockLog> {
        MessageResult(self.handle_pedir_lock_log(msg.estacion_id, msg.operacion_id))
    }
}

impl Handler<LiberarLockLog> for NodoCoordinador {
    type Result = MessageResult<LiberarLockLog>;

    fn handle(&mut self, msg: LiberarLockLog, _ctx: &mut Self::Context) -> MessageResult<LiberarLockLog> {
        MessageResult(self.handle_liberar_lock_log(
            msg.estacion_id,
            msg.operacion_id,
            msg.estado_actualizado,
            msg.nueva_entrada,
        ))
    }
}

// ── Registro de estaciones ──────────────────────────────────

impl Handler<RegistrarEstacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEstacion, _ctx: &mut Self::Context) {
        self.handle_registrar_estacion(msg.estacion_id, msg.coordenadas, msg.addr_tcp);
    }
}

impl Handler<NotificarEstadoEstacion> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: NotificarEstadoEstacion, _ctx: &mut Self::Context) {
        self.handle_notificar_estado_estacion(
            msg.estacion_id,
            msg.slots_libres,
            msg.slots_ocupados,
            msg.timestamp,
        );
    }
}

// ── Consultas de app ────────────────────────────────────────

impl Handler<ConsultarDisponibilidadCercana> for NodoCoordinador {
    type Result = MessageResult<ConsultarDisponibilidadCercana>;

    fn handle(
        &mut self,
        msg: ConsultarDisponibilidadCercana,
        _ctx: &mut Self::Context,
    ) -> MessageResult<ConsultarDisponibilidadCercana> {
        MessageResult(self.handle_consultar_disponibilidad(msg.usuario_id, msg.coordenadas, msg.radio_km))
    }
}

// ── Recuperación de logs ────────────────────────────────────

impl Handler<PedirLogCompleto> for NodoCoordinador {
    type Result = MessageResult<PedirLogCompleto>;

    fn handle(&mut self, _msg: PedirLogCompleto, _ctx: &mut Self::Context) -> MessageResult<PedirLogCompleto> {
        MessageResult(self.handle_pedir_log_completo())
    }
}

impl Handler<LogCompleto> for NodoCoordinador {
    type Result = ();

    fn handle(&mut self, msg: LogCompleto, _ctx: &mut Self::Context) {
        self.handle_log_completo(msg.entradas);
    }
}

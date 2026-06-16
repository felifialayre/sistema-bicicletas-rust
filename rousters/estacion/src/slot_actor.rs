use actix::{Actor, Addr, Context, Handler};
use common::{
    messages::{AsegurarSlot, BicicletaDetectada, LiberarSlot, SlotLiberado, SlotListo},
    types::EstadoSlot,
};

use crate::estacion::EstacionActor;

/// Actor que representa un slot físico individual de la estación.
///
/// Cada slot puede estar `Libre` u `Ocupado` por una bicicleta.
/// Responde a eventos simulados de aproximación de bicicletas y
/// a órdenes de la estación para liberar o asegurar una bici.
pub struct SlotActor {
    pub(crate) slot_id: u32,
    pub(crate) estado: EstadoSlot,
    pub(crate) addr_estacion: Addr<EstacionActor>,
}

#[allow(dead_code)]
impl SlotActor {
    /// Crea un nuevo `SlotActor`.
    ///
    /// # Arguments
    /// - `slot_id`: identificador del slot dentro de la estación.
    /// - `addr_estacion`: dirección del `EstacionActor` para notificar eventos.
    pub const fn new(slot_id: u32, addr_estacion: Addr<EstacionActor>) -> Self {
        Self {
            slot_id,
            estado: EstadoSlot::Libre,
            addr_estacion,
        }
    }
}

impl Actor for SlotActor {
    type Context = Context<Self>;
}

/// Una bicicleta se acerca al slot (simulado por consola).
impl Handler<BicicletaDetectada> for SlotActor {
    type Result = ();

    fn handle(&mut self, msg: BicicletaDetectada, _ctx: &mut Self::Context) {
        self.estado = EstadoSlot::Ocupado(msg.bici_id);
        self.addr_estacion.do_send(SlotListo {
            slot_id: self.slot_id,
            bici_id: msg.bici_id,
        });
    }
}

/// La estación ordena liberar la bici (alquiler exitoso).
impl Handler<LiberarSlot> for SlotActor {
    type Result = ();

    fn handle(&mut self, _msg: LiberarSlot, _ctx: &mut Self::Context) {
        self.estado = EstadoSlot::Libre;
    }
}

/// La estación ordena asegurar la bici (devolución).
impl Handler<AsegurarSlot> for SlotActor {
    type Result = ();

    fn handle(&mut self, msg: AsegurarSlot, _ctx: &mut Self::Context) {
        self.estado = EstadoSlot::Ocupado(msg.bici_id);
        self.addr_estacion.do_send(SlotLiberado {
            slot_id: self.slot_id,
        });
    }
}

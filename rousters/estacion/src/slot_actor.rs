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

#[cfg(test)]
mod tests {
    use actix::{Actor, Handler, Message, MessageResult};
    use common::types::Coordenadas;

    use super::*;
    use crate::estacion::EstacionActor;

    fn estacion_addr() -> Addr<EstacionActor> {
        EstacionActor::new(
            999,
            1,
            "127.0.0.1:0".into(),
            Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            vec![],
            "127.0.0.1:1".into(),
        )
        .start()
    }

    #[derive(Message)]
    #[rtype(result = "EstadoSlot")]
    struct GetEstado;

    impl Handler<GetEstado> for SlotActor {
        type Result = MessageResult<GetEstado>;

        fn handle(&mut self, _msg: GetEstado, _ctx: &mut Self::Context) -> MessageResult<GetEstado> {
            MessageResult(self.estado.clone())
        }
    }

    #[actix_rt::test]
    async fn test_slot_nuevo_esta_libre() {
        let estacion = estacion_addr();
        let addr = SlotActor::new(1, estacion).start();
        let estado = addr.send(GetEstado).await.unwrap();
        assert!(matches!(estado, EstadoSlot::Libre));
    }

    #[actix_rt::test]
    async fn test_bicicleta_detectada_ocupa_slot() {
        let estacion = estacion_addr();
        let addr = SlotActor::new(1, estacion).start();

        addr.send(BicicletaDetectada { bici_id: 42 })
            .await
            .unwrap();

        let estado = addr.send(GetEstado).await.unwrap();
        assert!(matches!(estado, EstadoSlot::Ocupado(42)));
    }

    #[actix_rt::test]
    async fn test_liberar_slot_libera() {
        let estacion = estacion_addr();
        let addr = SlotActor::new(1, estacion).start();

        addr.send(BicicletaDetectada { bici_id: 42 })
            .await
            .unwrap();
        addr.send(LiberarSlot { bici_id: 42 }).await.unwrap();

        let estado = addr.send(GetEstado).await.unwrap();
        assert!(matches!(estado, EstadoSlot::Libre));
    }

    #[actix_rt::test]
    async fn test_asegurar_slot_ocupa() {
        let estacion = estacion_addr();
        let addr = SlotActor::new(1, estacion).start();

        addr.send(AsegurarSlot { bici_id: 99 })
            .await
            .unwrap();

        let estado = addr.send(GetEstado).await.unwrap();
        assert!(matches!(estado, EstadoSlot::Ocupado(99)));
    }
}

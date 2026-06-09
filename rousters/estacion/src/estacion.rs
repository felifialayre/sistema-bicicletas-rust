mod actor_impls;
mod business_logic;
mod message_handlers;

use actix::Addr;
use common::{Coordenadas, EstadoSlot, InfoPrestamo};
use std::collections::HashMap;

use crate::administrador_red::AdministradorRed;
use crate::slot_actor::SlotActor;

/// Actor principal de la estación física.
#[allow(dead_code)]
pub struct EstacionActor {
    pub(crate) id: u32,
    pub(crate) coordenadas: Coordenadas,
    pub(crate) slots: Vec<Addr<SlotActor>>,
    pub(crate) estado_slots: Vec<EstadoSlot>,
    pub(crate) bicicletas_prestadas: HashMap<u32, InfoPrestamo>,
    pub(crate) addr_admin_red: Option<Addr<AdministradorRed>>,
    pub(crate) addr_procesador_pagos: String,
    pub(crate) coordinadores: Vec<String>,
    pub(crate) addr_lider_actual: Option<String>,
}

impl EstacionActor {
    pub fn new(
        id: u32,
        cant_slots: u32,
        _bind_addr: String,
        coordinadores: Vec<String>,
        addr_banco: String,
    ) -> Self {
        Self {
            id,
            coordenadas: Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            slots: Vec::new(),
            estado_slots: vec![EstadoSlot::Libre; cant_slots as usize],
            bicicletas_prestadas: HashMap::new(),
            addr_admin_red: None,
            addr_procesador_pagos: addr_banco,
            coordinadores,
            addr_lider_actual: None,
        }
    }
}

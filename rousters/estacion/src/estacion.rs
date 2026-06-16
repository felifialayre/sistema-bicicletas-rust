//! Actor principal del proceso `Estacion`.
//!
//! Contiene la lógica de negocio de alquiler y devolución, delega la
//! comunicación externa a `AdministradorRed` y maneja los `SlotActor`
//! internos.

mod actor_impls;
mod business_logic;
mod message_handlers;

use actix::{Addr, Message};
use common::types::{Coordenadas, EstadoSlot, InfoPrestamo};

use std::collections::HashMap;

use crate::administrador_red::AdministradorRed;
use crate::slot_actor::SlotActor;

#[derive(Message)]
#[rtype(result = "()")]
pub struct MostrarEstado;

/// Actor principal de la estación física.
///
/// Gestiona los slots, las bicicletas prestadas, la conexión con el líder
/// del clúster coordinador y con el procesador de pagos.
#[allow(dead_code)]
pub struct EstacionActor {
    /// Identificador único de la estación.
    pub(crate) id: u32,
    /// Coordenadas geográficas.
    pub(crate) coordenadas: Coordenadas,
    /// Direcciones de los actores `SlotActor` (uno por slot físico).
    pub(crate) slots: Vec<Addr<SlotActor>>,
    /// Estado de cada slot: `Libre` u `Ocupado(bici_id)`.
    pub(crate) estado_slots: Vec<EstadoSlot>,
    /// Mapa de bicicletas prestadas actualmente (`bici_id` → `InfoPrestamo`).
    pub(crate) bicicletas_prestadas: HashMap<u32, InfoPrestamo>,
    /// Dirección del `AdministradorRed` (creado al conectar con el coordinador).
    pub(crate) addr_admin_red: Option<Addr<AdministradorRed>>,
    /// Dirección TCP donde escucha esta estación.
    pub(crate) bind_addr: String,
    /// Dirección TCP del `ProcesadorPagos`.
    pub(crate) addr_procesador_pagos: String,
    /// Lista de direcciones TCP del clúster coordinador.
    pub(crate) coordinadores: Vec<String>,
    /// Dirección TCP del líder actual (descubierto dinámicamente).
    pub(crate) addr_lider_actual: Option<String>,
}

const SLOT_ID_MULTIPLICADOR: u32 = 100;

impl EstacionActor {
    /// Crea una nueva estación.
    ///
    /// # Arguments
    /// - `id`: identificador único de la estación.
    /// - `cant_slots`: cantidad de slots físicos.
    /// - `_bind_addr`: dirección TCP donde escuchar (reservada para network).
    /// - `coordinadores`: direcciones TCP del clúster coordinador.
    /// - `addr_banco`: dirección TCP del `ProcesadorPagos`.
    pub fn new(
        id: u32,
        cant_slots: u32,
        bind_addr: String,
        coordenadas_estacion: Coordenadas,
        coordinadores: Vec<String>,
        addr_banco: String,
    ) -> Self {
        let mut estado_slots = Vec::with_capacity(cant_slots as usize);
        let base = id * SLOT_ID_MULTIPLICADOR;
        for i in 0..cant_slots {
            if i < 5 {
                estado_slots.push(EstadoSlot::Ocupado(base + i));
            } else {
                estado_slots.push(EstadoSlot::Libre);
            }
        }
        Self {
            id,
            coordenadas: coordenadas_estacion,
            slots: Vec::new(),
            estado_slots,
            bicicletas_prestadas: HashMap::new(),
            addr_admin_red: None,
            bind_addr,
            addr_procesador_pagos: addr_banco,
            coordinadores,
            addr_lider_actual: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use common::types::Coordenadas;

    use super::*;

    fn estacion_base(id: u32, cant_slots: u32) -> EstacionActor {
        EstacionActor::new(
            id,
            cant_slots,
            "127.0.0.1:0".into(),
            Coordenadas {
                latitud: -34.0,
                longitud: -58.0,
            },
            vec![],
            "127.0.0.1:0".into(),
        )
    }

    #[test]
    fn test_new_asigna_id() {
        let e = estacion_base(7, 3);
        assert_eq!(e.id, 7);
    }

    #[test]
    fn test_new_crea_cantidad_correcta_de_slots() {
        let e = estacion_base(1, 5);
        assert_eq!(e.estado_slots.len(), 5);
    }

    #[test]
    fn test_new_todos_los_slots_ocupados() {
        let e = estacion_base(1, 4);
        assert!(e.estado_slots.iter().all(|s| matches!(s, EstadoSlot::Ocupado(_))));
    }

    #[test]
    fn test_slot_ids_segun_multiplicador() {
        let e = estacion_base(2, 3);
        assert!(matches!(&e.estado_slots[0], EstadoSlot::Ocupado(200)));
        assert!(matches!(&e.estado_slots[1], EstadoSlot::Ocupado(201)));
        assert!(matches!(&e.estado_slots[2], EstadoSlot::Ocupado(202)));
    }

    #[test]
    fn test_new_admin_red_none() {
        let e = estacion_base(1, 2);
        assert!(e.addr_admin_red.is_none());
    }

    #[test]
    fn test_new_bicicletas_prestadas_vacio() {
        let e = estacion_base(1, 2);
        assert!(e.bicicletas_prestadas.is_empty());
    }

    #[test]
    fn test_new_slots_inicializados() {
        let e = estacion_base(1, 2);
        assert!(e.slots.is_empty());
    }
}

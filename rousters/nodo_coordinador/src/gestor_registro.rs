use actix::{Actor, Context, Message};
use common::{Coordenadas, EstadoSlotsEstacion, InfoEstacionRegistrada};
use std::collections::HashMap;

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarEstacion {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstado {
    pub estacion_id: u32,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

pub struct GestorRegistro {
    pub(crate) estaciones_registradas: HashMap<u32, InfoEstacionRegistrada>,
    pub(crate) cache_estado_estaciones: HashMap<u32, EstadoSlotsEstacion>,
    pub(crate) radio_vecindad_km: f64,
}

impl GestorRegistro {
    pub fn new(radio_vecindad_km: f64) -> Self {
        Self {
            estaciones_registradas: HashMap::new(),
            cache_estado_estaciones: HashMap::new(),
            radio_vecindad_km,
        }
    }
}

impl Actor for GestorRegistro {
    type Context = Context<Self>;
}

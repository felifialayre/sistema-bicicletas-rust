use crate::types::Coordenadas;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionDisponibilidad {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
}

use crate::types::Coordenadas;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacionRegistrada {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

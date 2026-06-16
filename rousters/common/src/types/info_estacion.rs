use crate::types::Coordenadas;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoEstacion {
    pub id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

use crate::types::EstadoBicicleta;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoBici {
    pub bici_id: u32,
    pub estado: EstadoBicicleta,
    pub ultima_estacion_conocida: u32,
    pub usuario_actual: Option<u32>,
    pub timestamp_ultimo_evento: u64,
}

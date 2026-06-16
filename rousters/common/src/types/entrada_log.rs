use crate::types::TipoEvento;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntradaLog {
    pub operacion_id: String,
    pub tipo: TipoEvento,
    pub bici_id: u32,
    pub usuario_id: u32,
    pub estacion_id: u32,
    pub timestamp: u64,
    pub monto: Option<f64>,
}

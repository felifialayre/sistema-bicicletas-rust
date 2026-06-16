use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrestamoActivo {
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub addr_tcp_origen: String,
    pub timestamp_inicio: u64,
    pub transaccion_id: String,
}

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CobroPendiente {
    pub transaccion_id: u32,
    pub monto_final: f64,
    pub reintentos: u32,
}

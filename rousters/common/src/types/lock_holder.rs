use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockHolder {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub timestamp_otorgado: u64,
}

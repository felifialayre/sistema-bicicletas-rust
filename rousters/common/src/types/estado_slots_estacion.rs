use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoSlotsEstacion {
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

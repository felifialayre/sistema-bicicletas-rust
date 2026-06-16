use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoSlot {
    Libre,
    Ocupado(u32),
}

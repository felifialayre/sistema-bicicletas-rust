use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TipoEvento {
    Alquiler,
    Devolucion,
    RoboDetectado,
}

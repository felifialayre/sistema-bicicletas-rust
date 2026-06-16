use crate::types::EntradaLog;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperacionPendiente {
    pub nueva_entrada: EntradaLog,
    pub reintentos: u32,
}

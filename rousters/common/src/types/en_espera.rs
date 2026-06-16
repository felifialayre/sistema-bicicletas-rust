use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnEspera {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub addr_tcp_estacion: String,
}

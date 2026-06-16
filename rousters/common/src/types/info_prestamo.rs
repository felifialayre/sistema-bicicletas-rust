use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoPrestamo {
    pub usuario_id: u32,
    pub timestamp_inicio: u64,
    pub estacion_origen_id: u32,
    pub monto_preautorizado: f64,
    pub transaccion_id: String,
}

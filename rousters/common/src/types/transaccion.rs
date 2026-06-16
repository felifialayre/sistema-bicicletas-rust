use crate::types::EstadoTransaccion;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaccion {
    pub transaccion_id: String,
    pub usuario_id: u32,
    pub bici_id: u32,
    pub estacion_origen_id: u32,
    pub monto_preautorizado: f64,
    pub estado: EstadoTransaccion,
    pub timestamp_preautorizacion: u64,
    pub monto_cobrado: Option<f64>,
    pub timestamp_cobro: Option<u64>,
}

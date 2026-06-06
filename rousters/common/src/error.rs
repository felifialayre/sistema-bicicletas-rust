use log::error;
use std::time::{SystemTime, UNIX_EPOCH};

/// Retorna segundos desde UNIX_EPOCH. Si el reloj del sistema está mal,
/// loguea el error y devuelve 0.
pub fn timestamp_secs() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs(),
        Err(e) => {
            error!("Error obteniendo timestamp del sistema: {}", e);
            0
        }
    }
}

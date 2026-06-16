use log::error;
use std::time::{SystemTime, UNIX_EPOCH};

/// Retorna los segundos transcurridos desde `UNIX_EPOCH` hasta el momento actual.
///
/// # Returns
/// - [`u64`]: cantidad de segundos desde la época Unix.
///
/// Si el reloj del sistema falla, se loguea el error y se devuelve `0`.
#[must_use]
pub fn timestamp_secs() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs(),
        Err(e) => {
            error!("Error obteniendo timestamp del sistema: {e}");
            0
        }
    }
}

use common::{timestamp_secs, EstadoSlot, RespuestaOperacion};
use log::{error, info, warn};

use crate::error::EstacionError;
use super::EstacionActor;

impl EstacionActor {
    pub(crate) fn procesar_alquiler(
        &mut self,
        usuario_id: u32,
        slot_id: u32,
    ) -> RespuestaOperacion {
        let idx = slot_id as usize;
        if idx >= self.estado_slots.len() {
            return RespuestaOperacion {
                exito: false,
                mensaje: "Slot inválido".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
            };
        }

        match &self.estado_slots[idx] {
            EstadoSlot::Libre => RespuestaOperacion {
                exito: false,
                mensaje: "El slot está vacío".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
            },
            EstadoSlot::Ocupado(bici_id) => {
                let bici_id = *bici_id;
                // En modo normal: preautorizar pago, tomar lock, modificar snapshot
                self.estado_slots[idx] = EstadoSlot::Libre;
                info!(
                    "Estación {}: bici {} alquilada por usuario {}",
                    self.id, bici_id, usuario_id
                );
                RespuestaOperacion {
                    exito: true,
                    mensaje: "Alquiler exitoso".to_string(),
                    bici_id: Some(bici_id),
                    transaccion_id: Some(format!("{}-{}-{}", usuario_id, bici_id, timestamp_secs())),
                    monto: None,
                }
            }
        }
    }

    pub(crate) fn procesar_devolucion(
        &mut self,
        usuario_id: u32,
        bici_id: u32,
        slot_id: u32,
    ) -> RespuestaOperacion {
        let idx = slot_id as usize;
        if idx >= self.estado_slots.len() {
            return RespuestaOperacion {
                exito: false,
                mensaje: "Slot inválido".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
            };
        }

        match &self.estado_slots[idx] {
            EstadoSlot::Ocupado(_) => RespuestaOperacion {
                exito: false,
                mensaje: "El slot ya está ocupado".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
            },
            EstadoSlot::Libre => {
                self.estado_slots[idx] = EstadoSlot::Ocupado(bici_id);
                self.bicicletas_prestadas.remove(&bici_id);
                info!(
                    "Estación {}: bici {} devuelta por usuario {} en slot {}",
                    self.id, bici_id, usuario_id, slot_id
                );
                RespuestaOperacion {
                    exito: true,
                    mensaje: "Devolución exitosa".to_string(),
                    bici_id: None,
                    transaccion_id: None,
                    monto: Some(0.0),
                }
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn verificar_robos(&self) {
        let ahora = timestamp_secs();
        if ahora == 0 {
            error!("{}", EstacionError::SystemTime(
                "No se pudo obtener timestamp para verificación de robos".into()
            ));
            return;
        }
        let ocho_horas = 8 * 3600;

        for (bici_id, prestamo) in &self.bicicletas_prestadas {
            if ahora - prestamo.timestamp_inicio > ocho_horas {
                warn!(
                    "Estación {}: posible robo detectado para bici {}",
                    self.id, bici_id
                );
            }
        }
    }
}

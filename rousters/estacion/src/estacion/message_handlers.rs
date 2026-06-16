use common::{messages::RespuestaOperacion, types::EstadoSlot};
use log::{info, warn};

use super::EstacionActor;

#[allow(dead_code)]
impl EstacionActor {
    /// Maneja una solicitud de alquiler entrante.
    pub(crate) fn handle_solicitar_alquiler(
        &mut self,
        usuario_id: u32,
        slot_id: u32,
    ) -> RespuestaOperacion {
        info!(
            "Estación {}: solicitud de alquiler usuario={} slot={}",
            self.id, usuario_id, slot_id
        );
        self.procesar_alquiler(usuario_id, slot_id)
    }

    /// Maneja una solicitud de devolución entrante.
    pub(crate) fn handle_solicitar_devolucion(
        &mut self,
        usuario_id: u32,
        bici_id: u32,
        slot_id: u32,
    ) -> RespuestaOperacion {
        info!(
            "Estación {}: solicitud de devolución usuario={} bici={} slot={}",
            self.id, usuario_id, bici_id, slot_id
        );
        self.procesar_devolucion(usuario_id, bici_id, slot_id)
    }

    /// Procesa una confirmación de devolución desde otra estación.
    pub(crate) fn handle_confirmar_devolucion(
        &mut self,
        bici_id: u32,
        estacion_destino_id: u32,
        _timestamp: u64,
        monto_final: f64,
    ) {
        if let Some(_prestamo) = self.bicicletas_prestadas.remove(&bici_id) {
            info!(
                "Estación {}: bici {} devuelta en estación {}, monto cobrado=${:.2}",
                self.id, bici_id, estacion_destino_id, monto_final
            );
        } else {
            warn!(
                "Estación {}: confirmación de devolución para bici {} sin préstamo activo",
                self.id, bici_id
            );
        }
    }

    /// Responde una consulta de estado con los slots actuales.
    pub(crate) fn handle_consultar_estado(&self, consulta_id: u32) {
        let libres = self
            .estado_slots
            .iter()
            .filter(|s| matches!(s, EstadoSlot::Libre))
            .count();
        let ocupados = self
            .estado_slots
            .iter()
            .filter(|s| matches!(s, EstadoSlot::Ocupado(_)))
            .count();
        info!(
            "Estación {}: consulta {} - {} slots libres, {} ocupados, {} préstamos activos",
            self.id,
            consulta_id,
            libres,
            ocupados,
            self.bicicletas_prestadas.len()
        );
    }

    /// Procesa el resultado de una operación sobre el log global.
    pub(crate) fn handle_resultado_operacion_log(&mut self, operacion_id: u32, exito: bool) {
        info!(
            "Estación {}: resultado operación log {} éxito={}",
            self.id, operacion_id, exito
        );
    }
}

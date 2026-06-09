use common::RespuestaOperacion;
use log::info;

use super::EstacionActor;

#[allow(dead_code)]
impl EstacionActor {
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

    pub(crate) fn handle_confirmar_devolucion(
        &mut self,
        bici_id: u32,
        _estacion_destino_id: u32,
        _timestamp: u64,
        _monto_final: f64,
    ) {
        if let Some(_prestamo) = self.bicicletas_prestadas.get_mut(&bici_id) {}
    }

    pub(crate) fn handle_consultar_estado(&self, _consulta_id: u32) {}

    pub(crate) fn handle_resultado_operacion_log(
        &mut self,
        operacion_id: u32,
        exito: bool,
    ) {
        info!(
            "Estación {}: resultado operación log {} éxito={}",
            self.id, operacion_id, exito
        );
    }
}

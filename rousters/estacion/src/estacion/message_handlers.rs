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
    pub(crate) fn handle_resultado_operacion_log(&self, operacion_id: u32, exito: bool) {
        info!(
            "Estación {}: resultado operación log {} éxito={}",
            self.id, operacion_id, exito
        );
    }
}

#[cfg(test)]
mod tests {
    use common::types::{Coordenadas, InfoPrestamo};

    use super::*;

    fn estacion_base() -> EstacionActor {
        EstacionActor::new(
            1,
            3,
            "addr".into(),
            Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            vec![],
            "banco".into(),
        )
    }

    #[test]
    fn test_handle_solicitar_alquiler_delega_a_procesar_alquiler() {
        let mut e = estacion_base();
        // Slot 0 ocupado con bici 100
        e.estado_slots[0] = EstadoSlot::Ocupado(100);
        e.estado_slots[1] = EstadoSlot::Libre;

        let res = e.handle_solicitar_alquiler(7, 0);
        assert!(res.exito);
        assert_eq!(res.bici_id, Some(100));

        // Slot vacío debe fallar
        let res2 = e.handle_solicitar_alquiler(7, 1);
        assert!(!res2.exito);
        assert_eq!(res2.mensaje, "El slot está vacío");
    }

    #[test]
    fn test_handle_solicitar_devolucion_delega_a_procesar_devolucion() {
        let mut e = estacion_base();
        e.estado_slots[0] = EstadoSlot::Libre;

        let res = e.handle_solicitar_devolucion(7, 42, 0);
        assert!(res.exito);
        assert!(matches!(e.estado_slots[0], EstadoSlot::Ocupado(42)));
    }

    #[test]
    fn test_handle_confirmar_devolucion_con_prestamo_lo_remueve() {
        let mut e = estacion_base();
        e.bicicletas_prestadas.insert(
            42,
            InfoPrestamo {
                usuario_id: 7,
                timestamp_inicio: 1000,
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-1".into(),
            },
        );
        e.handle_confirmar_devolucion(42, 2, 2000, 5000.0);
        assert!(!e.bicicletas_prestadas.contains_key(&42));
    }

    #[test]
    fn test_handle_confirmar_devolucion_sin_prestamo_no_panicea() {
        let mut e = estacion_base();
        // No hay préstamo para bici 42
        e.handle_confirmar_devolucion(42, 2, 2000, 5000.0);
        // No debe panicear, solo loguear warning
        assert!(e.bicicletas_prestadas.is_empty());
    }

    #[test]
    fn test_handle_consultar_estado_no_panicea() {
        let e = estacion_base();
        e.handle_consultar_estado(1);
        // Solo loguea, no debe panicear
    }

    #[test]
    fn test_handle_resultado_operacion_log_no_panicea() {
        let e = estacion_base();
        e.handle_resultado_operacion_log(1, true);
        e.handle_resultado_operacion_log(2, false);
    }
}

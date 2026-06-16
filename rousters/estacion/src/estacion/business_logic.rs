use common::{
    messages::RespuestaOperacion,
    timestamp_secs,
    types::{EntradaLog, EstadoBici, EstadoBicicleta, EstadoSlot, InfoPrestamo, TipoEvento},
};
use log::{error, info, warn};
use rand::Rng;
use std::collections::HashMap;

use super::EstacionActor;
use crate::error::EstacionError;

impl EstacionActor {
    /// Procesa un alquiler: valida el slot, libera la bici y registra el préstamo.
    ///
    /// # Arguments
    /// - `usuario_id`: identificador del usuario que alquila.
    /// - `slot_id`: slot desde el que se retira la bici.
    ///
    /// # Returns
    /// - `RespuestaOperacion` con el resultado de la operación.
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
                addr_tcp_estacion: None,
            };
        }

        match &self.estado_slots[idx] {
            EstadoSlot::Libre => RespuestaOperacion {
                exito: false,
                mensaje: "El slot está vacío".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
                addr_tcp_estacion: None,
            },
            EstadoSlot::Ocupado(bici_id) => {
                let bici_id = *bici_id;
                self.estado_slots[idx] = EstadoSlot::Libre;
                let now = timestamp_secs();
                let transaccion_id = format!("{usuario_id}-{bici_id}-{now}");
                let monto_preautorizado = rand::thread_rng().gen_range(1.0..50.0);
                self.bicicletas_prestadas.insert(
                    bici_id,
                    InfoPrestamo {
                        usuario_id,
                        timestamp_inicio: now,
                        estacion_origen_id: self.id,
                        monto_preautorizado,
                        transaccion_id: transaccion_id.clone(),
                    },
                );
                info!(
                    "Estación {}: bici {} alquilada por usuario {} (tx: {})",
                    self.id, bici_id, usuario_id, transaccion_id
                );
                RespuestaOperacion {
                    exito: true,
                    mensaje: "Alquiler exitoso".to_string(),
                    bici_id: Some(bici_id),
                    transaccion_id: Some(transaccion_id),
                    monto: None,
                    addr_tcp_estacion: None,
                }
            }
        }
    }

    /// Procesa una devolución: valida el slot, asegura la bici y elimina el préstamo.
    ///
    /// # Arguments
    /// - `usuario_id`: identificador del usuario que devuelve.
    /// - `bici_id`: bicicleta que se devuelve.
    /// - `slot_id`: slot donde se asegura la bici.
    ///
    /// # Returns
    /// - `RespuestaOperacion` con el resultado de la operación.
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
                addr_tcp_estacion: None,
            };
        }

        match &self.estado_slots[idx] {
            EstadoSlot::Ocupado(_) => RespuestaOperacion {
                exito: false,
                mensaje: "El slot ya está ocupado".to_string(),
                bici_id: None,
                transaccion_id: None,
                monto: None,
                addr_tcp_estacion: None,
            },
            EstadoSlot::Libre => {
                self.estado_slots[idx] = EstadoSlot::Ocupado(bici_id);
                let ahora = timestamp_secs();
                let transaccion_id = self.bicicletas_prestadas.get(&bici_id).map_or_else(
                    || format!("{}-{}-{}", usuario_id, bici_id, ahora),
                    |p| p.transaccion_id.clone(),
                );
                let monto = self.bicicletas_prestadas.get(&bici_id).map_or_else(
                    || {
                        info!("Estación {}: bici {} sin registro de alquiler, cobrando monto fijo 1500", self.id, bici_id);
                        1500.0
                    },
                    |p| {
                        let horas = ((ahora.saturating_sub(p.timestamp_inicio) as f64) / 3600.0).ceil();
                        (horas * 1000.0).max(1000.0)
                    },
                );
                self.bicicletas_prestadas.remove(&bici_id);
                info!(
                    "Estación {}: bici {} devuelta por usuario {} en slot {}, monto=${:.0}",
                    self.id, bici_id, usuario_id, slot_id, monto
                );
                RespuestaOperacion {
                    exito: true,
                    mensaje: "Devolución exitosa".to_string(),
                    bici_id: None,
                    transaccion_id: Some(transaccion_id),
                    monto: Some(monto),
                    addr_tcp_estacion: None,
                }
            }
        }
    }

    /// Verifica si hay bicicletas prestadas por más de 8 horas (posible robo).
    #[allow(dead_code)]
    pub(crate) fn verificar_robos(&mut self) {
        const OCHO_HORAS: u64 = 8u64 * 3600;

        let ahora = timestamp_secs();
        if ahora == 0 {
            error!(
                "{}",
                EstacionError::SystemTime(
                    "No se pudo obtener timestamp para verificación de robos".into()
                )
            );
            return;
        }

        let robos: Vec<(u32, InfoPrestamo)> = self
            .bicicletas_prestadas
            .iter()
            .filter(|(_, prestamo)| ahora.saturating_sub(prestamo.timestamp_inicio) > OCHO_HORAS)
            .map(|(bici_id, prestamo)| (*bici_id, prestamo.clone()))
            .collect();

        for (bici_id, prestamo) in robos {
            warn!(
                "Estación {}: posible robo detectado para bici {} (usuario {}, hace {} min)",
                self.id,
                bici_id,
                prestamo.usuario_id,
                ahora.saturating_sub(prestamo.timestamp_inicio) / 60,
            );

            let mut estado_actualizado = HashMap::new();
            estado_actualizado.insert(
                bici_id,
                EstadoBici {
                    bici_id,
                    estado: EstadoBicicleta::PosibleRobo,
                    ultima_estacion_conocida: self.id,
                    usuario_actual: Some(prestamo.usuario_id),
                    timestamp_ultimo_evento: ahora,
                },
            );

            let entrada = EntradaLog {
                operacion_id: format!("robo-{}-{}", bici_id, prestamo.timestamp_inicio),
                tipo: TipoEvento::RoboDetectado,
                bici_id,
                usuario_id: prestamo.usuario_id,
                estacion_id: self.id,
                timestamp: ahora,
                monto: None,
            };

            if let Some(ref admin_red) = self.addr_admin_red {
                admin_red.do_send(crate::administrador_red::RegistrarRobo {
                    estado_actualizado,
                    entrada,
                });
            } else {
                warn!(
                    "Estación {}: AdministradorRed no disponible, robo de bici {} no registrado en log",
                    self.id, bici_id
                );
            }

            self.bicicletas_prestadas.remove(&bici_id);
        }
    }
}

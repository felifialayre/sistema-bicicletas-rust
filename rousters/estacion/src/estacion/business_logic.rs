use common::{timestamp_secs, EntradaLog, EstadoBici, EstadoBicicleta, EstadoSlot, InfoPrestamo, RespuestaOperacion, TipoEvento};
use std::collections::HashMap;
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
    pub(crate) fn verificar_robos(&mut self) {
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
 
        const OCHO_HORAS: u64 = 8 * 3600;
 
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

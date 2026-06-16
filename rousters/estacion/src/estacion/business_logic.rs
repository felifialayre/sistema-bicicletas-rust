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

#[cfg(test)]
mod tests {
    use common::types::Coordenadas;

    use super::*;

    fn estacion_con_slots(cant_slots: u32, ocupados: &[(usize, u32)]) -> EstacionActor {
        let mut e = EstacionActor::new(
            1,
            cant_slots,
            "addr".into(),
            Coordenadas {
                latitud: 0.0,
                longitud: 0.0,
            },
            vec![],
            "banco".into(),
        );
        for &(idx, bici_id) in ocupados {
            if idx < e.estado_slots.len() {
                e.estado_slots[idx] = EstadoSlot::Ocupado(bici_id);
            }
        }
        e
    }

    // ─── procesar_alquiler ─────────────────────────────────────────────

    #[test]
    fn test_alquiler_slot_invalido_falla() {
        let mut e = estacion_con_slots(3, &[(0, 10), (1, 20), (2, 30)]);
        let res = e.procesar_alquiler(99, 5);
        assert!(!res.exito);
        assert_eq!(res.mensaje, "Slot inválido");
    }

    #[test]
    fn test_alquiler_slot_libre_falla() {
        // Slot 1 se deja Libre
        let mut e = estacion_con_slots(3, &[(0, 10), (2, 30)]);
        e.estado_slots[1] = EstadoSlot::Libre;
        let res = e.procesar_alquiler(99, 1);
        assert!(!res.exito);
        assert_eq!(res.mensaje, "El slot está vacío");
    }

    #[test]
    fn test_alquiler_exitoso_libera_slot() {
        let mut e = estacion_con_slots(2, &[(0, 10), (1, 20)]);
        let res = e.procesar_alquiler(5, 0);
        assert!(res.exito);
        assert_eq!(res.mensaje, "Alquiler exitoso");
        assert_eq!(res.bici_id, Some(10));
        assert!(res.transaccion_id.is_some());
        // Slot debe quedar Libre
        assert!(matches!(e.estado_slots[0], EstadoSlot::Libre));
    }

    #[test]
    fn test_alquiler_exitoso_registra_prestamo() {
        let mut e = estacion_con_slots(2, &[(0, 10), (1, 20)]);
        let res = e.procesar_alquiler(5, 1);
        assert!(res.exito);
        let prestamo = e.bicicletas_prestadas.get(&20);
        assert!(prestamo.is_some());
        let p = prestamo.unwrap();
        assert_eq!(p.usuario_id, 5);
        assert_eq!(p.estacion_origen_id, 1);
        // transaccion_id debe coincidir
        assert_eq!(res.transaccion_id, Some(p.transaccion_id.clone()));
    }

    // ─── procesar_devolucion ───────────────────────────────────────────

    #[test]
    fn test_devolucion_slot_invalido_falla() {
        let mut e = estacion_con_slots(2, &[(0, 10), (1, 20)]);
        let res = e.procesar_devolucion(5, 10, 5);
        assert!(!res.exito);
        assert_eq!(res.mensaje, "Slot inválido");
    }

    #[test]
    fn test_devolucion_slot_ocupado_falla() {
        let mut e = estacion_con_slots(2, &[(0, 10), (1, 20)]);
        let res = e.procesar_devolucion(5, 30, 0);
        assert!(!res.exito);
        assert_eq!(res.mensaje, "El slot ya está ocupado");
    }

    #[test]
    fn test_devolucion_exitosa_ocupa_slot() {
        let mut e = estacion_con_slots(2, &[(0, 10), (1, 20)]);
        e.estado_slots[1] = EstadoSlot::Libre;
        let res = e.procesar_devolucion(5, 99, 1);
        assert!(res.exito);
        assert!(matches!(e.estado_slots[1], EstadoSlot::Ocupado(99)));
    }

    #[test]
    fn test_devolucion_sin_prestamo_previo_cobra_fijo() {
        let mut e = estacion_con_slots(2, &[(0, 10)]);
        e.estado_slots[1] = EstadoSlot::Libre;
        let res = e.procesar_devolucion(5, 99, 1);
        assert!(res.exito);
        assert_eq!(res.monto, Some(1500.0));
    }

    #[test]
    fn test_devolucion_con_prestamo_calcula_monto() {
        let mut e = estacion_con_slots(2, &[(0, 10)]);
        // Simular un préstamo que empezó hace 1 hora
        let inicio = timestamp_secs() - 3600;
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: inicio,
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-1".into(),
            },
        );
        e.estado_slots[1] = EstadoSlot::Libre;
        let res = e.procesar_devolucion(5, 99, 1);
        assert!(res.exito);
        // 1 hora redondeado para arriba = 1 hora → 1 * 1000 = 1000
        let monto = res.monto.unwrap();
        assert!(monto >= 1000.0, "monto mínimo 1000, obtenido {monto}");
    }

    #[test]
    fn test_devolucion_elimina_prestamo() {
        let mut e = estacion_con_slots(2, &[(0, 10)]);
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: timestamp_secs(),
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-1".into(),
            },
        );
        e.estado_slots[1] = EstadoSlot::Libre;
        e.procesar_devolucion(5, 99, 1);
        assert!(!e.bicicletas_prestadas.contains_key(&99));
    }

    #[test]
    fn test_devolucion_recupera_transaccion_id_del_prestamo() {
        let mut e = estacion_con_slots(2, &[(0, 10)]);
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: timestamp_secs(),
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-prestamo".into(),
            },
        );
        e.estado_slots[1] = EstadoSlot::Libre;
        let res = e.procesar_devolucion(5, 99, 1);
        assert_eq!(res.transaccion_id, Some("tx-prestamo".into()));
    }

    // ─── verificar_robos ───────────────────────────────────────────────

    #[test]
    fn test_verificar_robos_sin_prestamos() {
        let mut e = estacion_con_slots(1, &[(0, 10)]);
        // No debe panicear ni modificar nada
        e.verificar_robos();
        assert!(e.bicicletas_prestadas.is_empty());
    }

    #[test]
    fn test_verificar_robos_prestamo_reciente_no_detecta() {
        let mut e = estacion_con_slots(1, &[(0, 10)]);
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: timestamp_secs(), // justo ahora
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-1".into(),
            },
        );
        e.verificar_robos();
        // El préstamo debe seguir vigente
        assert!(e.bicicletas_prestadas.contains_key(&99));
    }

    #[test]
    fn test_verificar_robos_prestamo_antiguo_remueve() {
        let mut e = estacion_con_slots(1, &[(0, 10)]);
        let muy_viejo = timestamp_secs() - 9 * 3600; // hace 9 horas
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: muy_viejo,
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-1".into(),
            },
        );
        e.verificar_robos();
        // El préstamo debe haberse removido (robo detectado)
        assert!(
            !e.bicicletas_prestadas.contains_key(&99),
            "préstamo con más de 8h debe detectarse como robo y eliminarse"
        );
    }

    #[test]
    fn test_verificar_robos_mixto_detecta_solo_antiguos() {
        let mut e = estacion_con_slots(1, &[(0, 10)]);
        let muy_viejo = timestamp_secs() - 9 * 3600;
        e.bicicletas_prestadas.insert(
            99,
            InfoPrestamo {
                usuario_id: 5,
                timestamp_inicio: muy_viejo,
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-viejo".into(),
            },
        );
        e.bicicletas_prestadas.insert(
            100,
            InfoPrestamo {
                usuario_id: 6,
                timestamp_inicio: timestamp_secs(), // reciente
                estacion_origen_id: 1,
                monto_preautorizado: 10.0,
                transaccion_id: "tx-reciente".into(),
            },
        );
        e.verificar_robos();
        assert!(!e.bicicletas_prestadas.contains_key(&99), "bici 99 debe removerse por robo");
        assert!(e.bicicletas_prestadas.contains_key(&100), "bici 100 debe mantenerse");
    }
}

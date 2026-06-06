use common::*;
use log::info;
use std::collections::HashMap;

use super::NodoCoordinador;

impl NodoCoordinador {
    pub(crate) fn handle_eleccion(&mut self, id_nodo: u32) {
        info!("Nodo {}: recibo Elección de nodo {}", self.id, id_nodo);
    }

    pub(crate) fn handle_ok_bully(&mut self) {
        info!("Nodo {}: recibo Ok en elección", self.id);
    }

    pub(crate) fn handle_coordinador(&mut self, id_lider: u32, addr_tcp: String) {
        info!("Nodo {}: nuevo líder es {}", self.id, id_lider);
        self.id_lider = Some(id_lider);
        self.addr_lider = Some(addr_tcp);
        self.rol = if id_lider == self.id {
            RolNodo::Lider
        } else {
            RolNodo::Normal
        };
        self.en_eleccion = false;
    }

    pub(crate) fn handle_quien_es_lider(&self) -> InfoLider {
        InfoLider {
            id_lider: self.id_lider.unwrap_or(self.id),
            addr_tcp_lider: self
                .addr_lider
                .clone()
                .unwrap_or_else(|| self.bind_addr.clone()),
        }
    }

    pub(crate) fn handle_pedir_lock_log(
        &mut self,
        estacion_id: u32,
        operacion_id: String,
    ) -> RespuestaLockLog {
        // Delegar en GestorLog
        RespuestaLockLog {
            operacion_id,
            otorgado: false,
            estado_actual: HashMap::new(),
        }
    }

    pub(crate) fn handle_liberar_lock_log(
        &mut self,
        _estacion_id: u32,
        operacion_id: String,
        _estado_actualizado: HashMap<u32, EstadoBici>,
        _nueva_entrada: EntradaLog,
    ) -> LockLiberado {
        // Delegar en GestorLog
        LockLiberado {
            operacion_id,
            exito: true,
        }
    }

    pub(crate) fn handle_registrar_estacion(
        &mut self,
        _estacion_id: u32,
        _coordenadas: Coordenadas,
        _addr_tcp: String,
    ) {}

    pub(crate) fn handle_notificar_estado_estacion(
        &mut self,
        _estacion_id: u32,
        _slots_libres: u32,
        _slots_ocupados: u32,
        _timestamp: u64,
    ) {}

    pub(crate) fn handle_consultar_disponibilidad(
        &self,
        _usuario_id: u32,
        _coordenadas: Coordenadas,
        _radio_km: f64,
    ) -> RespuestaDisponibilidadCercana {
        RespuestaDisponibilidadCercana {
            estaciones: Vec::new(),
        }
    }

    pub(crate) fn handle_pedir_log_completo(&self) -> LogCompleto {
        LogCompleto {
            entradas: Vec::new(),
        }
    }

    pub(crate) fn handle_log_completo(&mut self, _entradas: Vec<EntradaLog>) {}
}

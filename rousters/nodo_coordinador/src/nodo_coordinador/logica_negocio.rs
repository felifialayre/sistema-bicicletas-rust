use common::RolNodo;
use log::{info, warn};

use super::NodoCoordinador;
use crate::gestor_lider::IniciarHeartbeats;
use crate::merge_logs::merge_logs;
use crate::gestor_log::ImportarEntradas;


impl NodoCoordinador {
    pub(crate) fn iniciar_eleccion(&mut self) {
        info!("Nodo {}: iniciando elección", self.id);
        self.en_eleccion = true;

        let hay_mayores = self.nodos_vecinos.keys().any(|id| *id > self.id);
        if !hay_mayores {
            self.convertirse_en_lider();
        }
    }

    pub(crate) fn convertirse_en_lider(&mut self) {
        info!("Nodo {}: me convierto en líder", self.id);
        self.rol = RolNodo::Lider;
        self.id_lider = Some(self.id);
        self.addr_lider = Some(self.bind_addr.clone());
        self.en_eleccion = false;

        if let Some(ref addr) = self.gestor_lider {
            addr.do_send(IniciarHeartbeats);
        }

        self.recuperar_estado_global();
    }

    pub(crate) fn recuperar_estado_global(&mut self) {
        info!(
            "Nodo {}: iniciando recuperación de estado global ({} vecinos conocidos)",
            self.id,
            self.nodos_vecinos.len()
        );

        let gestor_log = match &self.gestor_log {
            Some(addr) => addr.clone(),
            None => {
                warn!("Nodo {}: GestorLog no disponible, recuperación abortada", self.id);
                return;
            }
        };

        // TODO. Terminar cuando este listo TCP

        info!(
            "Nodo {}: importando log propio (TCP pendiente para logs de vecinos)",
            self.id
        );

        let gestor_log_clone = gestor_log.clone();
        actix::spawn(async move {
            match gestor_log_clone.send(crate::gestor_log::ObtenerLogCompleto).await {
                Ok(entradas_propias) => {
                    let mergeado = merge_logs(vec![entradas_propias]);
                    gestor_log_clone.do_send(ImportarEntradas { entradas: mergeado });
                    info!("Recuperación de estado completada (solo log propio por ahora)");
                }
                Err(e) => {
                    warn!("Error obteniendo log propio para recuperación: {}", e);
                }
            }
        });
    }

    pub(crate) fn handle_log_completo_de_vecino(
        &mut self,
        _nodo_id: u32,
        entradas: Vec<common::EntradaLog>,
    ) {
        // TODO. Terminar cuando este listo TCP

        info!(
            "Nodo {}: recibidas {} entradas de un vecino (pendiente de integración TCP)",
            self.id,
            entradas.len()
        );
    }
}

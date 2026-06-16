use super::NodoCoordinador;
use common::messages::InfoLider;
use log::info;

impl NodoCoordinador {
    /// Maneja un mensaje `Ok` durante una elección Bully.
    pub(crate) fn handle_ok_bully(&mut self) {
        info!("Nodo {}: recibo Ok en elección", self.id);
        self.en_eleccion = false;
    }

    /// Responde quién es el líder actual del clúster.
    pub(crate) fn handle_quien_es_lider(&self) -> InfoLider {
        InfoLider {
            id_lider: self.id_lider.map_or(self.id, |id| id),
            addr_tcp_lider: self
                .addr_lider
                .clone()
                .unwrap_or_else(|| self.bind_addr.clone()),
        }
    }
}

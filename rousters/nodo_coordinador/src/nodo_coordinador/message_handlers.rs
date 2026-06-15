use super::NodoCoordinador;
use common::*;
use log::info;

impl NodoCoordinador {
    /// Maneja un mensaje `Ok` durante una elección Bully.
    pub(crate) fn handle_ok_bully(&mut self) {
        info!("Nodo {}: recibo Ok en elección", self.id);
        self.en_eleccion = false;
    }

    /// Procesa el anuncio de un nuevo coordinador.
    pub(crate) fn handle_coordinador(&mut self, id_lider: u32, addr_tcp: String) {
        info!("Nodo {}: nuevo líder es {}", self.id, id_lider);
        self.manejar_coordinador_recibido(id_lider, addr_tcp);
    }

    /// Responde quién es el líder actual del clúster.
    pub(crate) fn handle_quien_es_lider(&self) -> InfoLider {
        InfoLider {
            id_lider: match self.id_lider {
                Some(id) => id,
                None => self.id,
            },
            addr_tcp_lider: match self.addr_lider.clone() {
                Some(addr) => addr,
                None => self.bind_addr.clone(),
            },
        }
    }
}

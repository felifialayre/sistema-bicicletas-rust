use super::NodoCoordinador;
use common::*;
use log::info;

impl NodoCoordinador {
    /// Maneja un mensaje `Eleccion` del algoritmo Bully.
    ///
    /// Si el ID del remitente es menor al propio, inicia su propia elección.
    pub(crate) fn handle_eleccion(&mut self, id_nodo: u32) {
        info!(
            "Nodo {}: recibo Elección de nodo {}",
            self.id, id_nodo
        );
        if id_nodo < self.id {
            info!("Nodo {}: nodo {} tiene menor ID, inicio mi propia elección", self.id, id_nodo);
            self.iniciar_eleccion();
        }
    }

    /// Maneja un mensaje `Ok` durante una elección Bully.
    ///
    /// Al recibir `Ok` de un nodo mayor, detiene la elección propia.
    pub(crate) fn handle_ok_bully(&mut self) {
        info!("Nodo {}: recibo Ok en elección", self.id);
        self.en_eleccion = false;
    }

    /// Procesa el anuncio de un nuevo coordinador.
    ///
    /// Actualiza el rol y la información del líder. Si el ID del nuevo
    /// líder coincide con el propio, pasa a `Lider`; si no, a `Normal`.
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

    /// Responde quién es el líder actual del clúster.
    pub(crate) fn handle_quien_es_lider(&self) -> InfoLider {
        InfoLider {
            id_lider: self.id_lider.unwrap_or(self.id),
            addr_tcp_lider: self
                .addr_lider
                .clone()
                .unwrap_or_else(|| self.bind_addr.clone()),
        }
    }
}

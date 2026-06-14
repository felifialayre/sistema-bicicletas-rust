use super::NodoCoordinador;
use common::*;
use log::info;

impl NodoCoordinador {
    pub(crate) fn handle_eleccion(&mut self, id_nodo: u32, ctx: &mut actix::Context<Self>) {
        info!(
            "Nodo {}: recibo Elección de nodo {}",
            self.id, id_nodo
        );
        if id_nodo < self.id {
            info!("Nodo {}: nodo {} tiene menor ID, inicio mi propia elección", self.id, id_nodo);
            self.iniciar_eleccion(ctx);
        }
    }

    pub(crate) fn handle_ok_bully(&mut self) {
        info!("Nodo {}: recibo Ok en elección", self.id);
        self.en_eleccion = false;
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
}

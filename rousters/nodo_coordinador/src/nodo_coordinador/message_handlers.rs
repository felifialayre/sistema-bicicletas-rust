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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_handle_quien_es_lider_con_lider_explicito() {
        let mut nodo = NodoCoordinador::new(1, "addr1".into(), vec![]);
        nodo.id_lider = Some(5);
        nodo.addr_lider = Some("addr5".into());
        let info = nodo.handle_quien_es_lider();
        assert_eq!(info.id_lider, 5u32);
        assert_eq!(info.addr_tcp_lider, "addr5");
    }

    #[test]
    fn test_handle_quien_es_lider_sin_lider_devuelve_self() {
        let nodo = NodoCoordinador::new(1, "yo_addr".into(), vec![]);
        let info = nodo.handle_quien_es_lider();
        assert_eq!(info.id_lider, 1u32);
        assert_eq!(info.addr_tcp_lider, "yo_addr");
    }

    #[test]
    fn test_handle_ok_bully_detiene_eleccion() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.en_eleccion = true;
        nodo.handle_ok_bully();
        assert!(!nodo.en_eleccion);
    }

    #[test]
    fn test_handle_ok_bully_sin_eleccion_sigue_false() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.handle_ok_bully();
        assert!(!nodo.en_eleccion);
    }
}

use common::RolNodo;
use log::info;

use super::NodoCoordinador;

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
    }

    pub(crate) fn recuperar_estado_global(&mut self) {}
}

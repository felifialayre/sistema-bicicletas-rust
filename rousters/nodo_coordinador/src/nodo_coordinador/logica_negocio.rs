use common::RolNodo;
use log::info;

use super::NodoCoordinador;
use crate::gestor_lider::IniciarHeartbeats;

impl NodoCoordinador {
    /// Inicia una elección Bully.
    ///
    /// Si no hay nodos vecinos con ID mayor, se autoproclama líder
    /// inmediatamente.
    pub(crate) fn iniciar_eleccion(&mut self) {
        info!("Nodo {}: iniciando elección", self.id);
        self.en_eleccion = true;

        let hay_mayores = self.nodos_vecinos.keys().any(|id| *id > self.id);
        if !hay_mayores {
            self.convertirse_en_lider();
        }
    }

    /// Se autoproclama líder del clúster.
    ///
    /// Actualiza el rol a `Lider` y notifica al `GestorLider` para que
    /// inicie los heartbeats.
    pub(crate) fn convertirse_en_lider(&mut self) {
        info!("Nodo {}: me convierto en líder", self.id);
        self.rol = RolNodo::Lider;
        self.id_lider = Some(self.id);
        self.addr_lider = Some(self.bind_addr.clone());
        self.en_eleccion = false;

        if let Some(ref addr) = self.gestor_lider {
            addr.do_send(IniciarHeartbeats);
        }
    }

    /// Recupera el estado global tras convertirse en líder (pendiente).
    ///
    /// Debería enviar `PedirLogCompleto` a los demás nodos y hacer merge.
    #[allow(dead_code)]
    pub(crate) fn recuperar_estado_global(&mut self) {
        info!("Nodo {}: recuperando estado global (pendiente de implementación TCP)", self.id);
    }
}

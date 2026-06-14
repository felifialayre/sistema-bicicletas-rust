use::actix::{AsyncContext, Context};
use common::{EntradaLog, RolNodo};
use log::{info, warn};
use network::EnviarMensaje;
use std::time::Duration;
 
use super::NodoCoordinador;
use crate::gestor_lider::IniciarHeartbeats;
use crate::gestor_log::{ImportarEntradas, ObtenerLogCompleto};
use crate::merge_logs::merge_logs;

const TIMEOUT_RECOLECCION_LOGS: Duration = Duration::from_secs(5);

impl NodoCoordinador {
    pub(crate) fn iniciar_eleccion(&mut self, ctx: &mut Context<Self>) {
        info!("Nodo {}: iniciando elección", self.id);
        self.en_eleccion = true;

        let hay_mayores = self.nodos_vecinos.keys().any(|id| *id > self.id);
        if !hay_mayores {
            self.convertirse_en_lider(ctx);
        }
    }

    pub(crate) fn convertirse_en_lider(&mut self, ctx: &mut Context<Self>) {
        info!("Nodo {}: me convierto en líder", self.id);
        self.rol = RolNodo::Lider;
        self.id_lider = Some(self.id);
        self.addr_lider = Some(self.bind_addr.clone());
        self.en_eleccion = false;

        if let Some(ref addr) = self.gestor_lider {
            addr.do_send(IniciarHeartbeats);
        }

        self.recuperar_estado_global(ctx);
    }

    pub(crate) fn recuperar_estado_global(&mut self, ctx: &mut Context<Self>) {
        let gestor_log = match &self.gestor_log {
            Some(addr) => addr.clone(),
            None => {
                warn!("Nodo {}: GestorLog no disponible, recuperación abortada", self.id);
                return;
            }
        };

        self.logs_recibidos_vecinos.clear();
        self.vecinos_pendientes_log = self.nodos_vecinos.keys().cloned().collect();

        info!(
            "Nodo {}: iniciando recuperación, esperando logs de {} vecinos",
            self.id,
            self.vecinos_pendientes_log.len()
        );

        for (nodo_id, handler) in &self.nodos_vecinos {
            info!("Nodo {}: pidiendo log al vecino {}", self.id, nodo_id);
            handler.do_send(EnviarMensaje {
                tipo: "PedirLogCompleto".to_string(),
                contenido: "{}".to_string(),
                destino: String::new(),
            });
        }

        if self.vecinos_pendientes_log.is_empty() {
            info!("Nodo {}: sin vecinos, mergeando solo log propio", self.id);
            let gestor_log_clone = gestor_log.clone();
            actix::spawn(async move {
                let log_propio = gestor_log_clone
                    .send(ObtenerLogCompleto)
                    .await
                    .unwrap_or_default();
                let mergeado = merge_logs(vec![log_propio]);
                gestor_log_clone.do_send(ImportarEntradas { entradas: mergeado });
                info!("Recuperación completada (nodo único)");
            });
            return;
        }

        ctx.run_later(TIMEOUT_RECOLECCION_LOGS, |act, _ctx| {
            if !act.vecinos_pendientes_log.is_empty() {
                info!("Nodo {}: timeout de recolección expirado, forzando merge con lo que hay", act.id);
                act.aplicar_merge_logs();
            }
        });

        info!(
            "Nodo {}: esperando {}s para recolectar logs de vecinos",
            self.id,
            TIMEOUT_RECOLECCION_LOGS.as_secs()
        );
    }

    pub(crate) fn handle_log_completo_de_vecino(
        &mut self,
        nodo_id: u32,
        entradas: Vec<EntradaLog>,
    ) {
        if !self.vecinos_pendientes_log.contains(&nodo_id) {
            warn!(
                "Nodo {}: LogCompleto de nodo {} inesperado o duplicado, ignorando",
                self.id, nodo_id
            );
            return;
        }
 
        info!(
            "Nodo {}: recibidas {} entradas del nodo {}",
            self.id,
            entradas.len(),
            nodo_id
        );
 
        self.logs_recibidos_vecinos.insert(nodo_id, entradas);
        self.vecinos_pendientes_log.remove(&nodo_id);
 
        if self.vecinos_pendientes_log.is_empty() {
            info!("Nodo {}: todos los logs recibidos, aplicando merge", self.id);
            self.aplicar_merge_logs();
        }
    }

    pub(crate) fn aplicar_merge_logs(&mut self) {
        let gestor_log = match &self.gestor_log {
            Some(addr) => addr.clone(),
            None => {
                warn!("Nodo {}: GestorLog no disponible al aplicar merge", self.id);
                return;
            }
        };
 
        // Recolectamos todos los logs de vecinos acumulados.
        let logs_vecinos: Vec<Vec<EntradaLog>> = self.logs_recibidos_vecinos.values().cloned().collect();
 
        if !self.vecinos_pendientes_log.is_empty() {
            warn!(
                "Nodo {}: aplicando merge con timeout — faltan logs de {:?}",
                self.id, self.vecinos_pendientes_log
            );
        }
 
        // Limpiamos el estado de recuperación.
        self.logs_recibidos_vecinos.clear();
        self.vecinos_pendientes_log.clear();
 
        // Pedimos el log propio y mergeamos todo.
        actix::spawn(async move {
            let log_propio = gestor_log
                .send(ObtenerLogCompleto)
                .await
                .unwrap_or_default();
 
            let mut todos = vec![log_propio];
            todos.extend(logs_vecinos);
 
            let mergeado = merge_logs(todos);
            let n = mergeado.len();
            gestor_log.do_send(ImportarEntradas { entradas: mergeado });
            info!("Recuperación completada: {} entradas mergeadas", n);
        });
    }
}

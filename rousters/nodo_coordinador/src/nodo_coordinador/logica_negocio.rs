use actix::{AsyncContext, Context};
use common::{
    messages::{Coordinador, Eleccion},
    types::{EntradaLog, RolNodo},
};
use log::{info, warn};
use network::{CommunicationHandler, EnviarMensaje};
use std::time::Duration;

use super::NodoCoordinador;
use crate::gestor_log::{ImportarEntradas, ObtenerLogCompleto};
use crate::merge_logs::merge_logs;

/// Tiempo máximo de espera para recolectar logs de vecinos durante
/// la recuperación posterior a una elección.
const TIMEOUT_RECOLECCION_LOGS: Duration = Duration::from_secs(5);
/// Tiempo de espera para recibir respuestas `Ok` durante una elección Bully.
const TIMEOUT_ELECCION: Duration = Duration::from_secs(3);

impl NodoCoordinador {
    /// Inicia una **elección Bully**.
    ///
    /// Envía `Eleccion` a todos los vecinos con ID mayor al propio.
    /// Si no hay vecinos con ID mayor, se proclama líder inmediatamente.
    /// Configura un timeout: si no se reciben todos los `Ok` a tiempo,
    /// el nodo asume que los nodos mayores fallaron y se proclama líder.
    pub(crate) fn iniciar_eleccion(&mut self, ctx: &mut Context<Self>) {
        if self.rol == RolNodo::Lider {
            info!("Nodo {}: ya soy líder, ignorando elección", self.id);
            return;
        }
        info!("Nodo {}: iniciando elección", self.id);
        self.en_eleccion = true;
        self.esperando_oks.clear();

        // Enviar Eleccion a todos los vecinos con ID mayor
        let mayores: Vec<(u32, &actix::Addr<CommunicationHandler>)> = self
            .nodos_vecinos
            .iter()
            .filter(|(id, _)| **id > self.id)
            .map(|(id, h)| (*id, h))
            .collect();

        if mayores.is_empty() {
            info!(
                "Nodo {}: sin vecinos con ID mayor, soy el nuevo líder",
                self.id
            );
            self.convertirse_en_lider(ctx);
            return;
        }

        let payload = serde_json::to_string(&Eleccion { id_nodo: self.id }).unwrap_or_default();
        for (nodo_id, handler) in &mayores {
            info!("Nodo {}: enviando Elección a nodo {}", self.id, nodo_id);
            handler.do_send(EnviarMensaje {
                tipo: "Eleccion".to_string(),
                contenido: payload.clone(),
                destino: String::new(),
            });
            self.esperando_oks.insert(*nodo_id);
        }

        // Timeout de elección: si no recibimos Ok en T segundos, somos líder
        let _addr = ctx.address();
        ctx.run_later(TIMEOUT_ELECCION, move |act, ctx| {
            if act.en_eleccion && !act.esperando_oks.is_empty() {
                info!(
                    "Nodo {}: timeout de elección, {} nodos no respondieron. Me proclamo líder.",
                    act.id,
                    act.esperando_oks.len()
                );
                act.esperando_oks.clear();
                act.convertirse_en_lider(ctx);
            }
        });
    }

    /// Maneja un mensaje `Eleccion` recibido de otro nodo.
    ///
    /// Si el remitente tiene ID menor → responde `Ok` e inicia su propia
    /// elección (a menos que ya sea líder). Si el remitente tiene ID mayor,
    /// no hace nada (él ganará la elección).
    pub(crate) fn manejar_eleccion_recibida(
        &mut self,
        id_nodo_remitente: u32,
        ctx: &mut Context<Self>,
    ) {
        info!(
            "Nodo {}: recibo Elección de nodo {}",
            self.id, id_nodo_remitente
        );

        if id_nodo_remitente < self.id {
            // Responder Ok al remitente con nuestra identidad
            let ok_payload = serde_json::json!({"id": self.id});
            let ok_contenido =
                serde_json::to_string(&ok_payload).unwrap_or_else(|_| "{}".to_string());
            self.enviar_a_vecino(id_nodo_remitente, "Ok", &ok_contenido);
            // Iniciar nuestra propia elección (solo si no soy líder)
            if self.rol != RolNodo::Lider {
                self.iniciar_eleccion(ctx);
            }
        }
        // Si el remitente tiene ID mayor, no hacemos nada (él ganará)
    }

    /// Procesa un `Ok` recibido como respuesta a una elección Bully.
    ///
    /// Elimina al remitente de `esperando_oks` y detiene la elección propia
    /// (cede ante el nodo mayor que responderá o se proclamará líder).
    pub(crate) fn manejar_ok_recibido(&mut self, id_nodo: u32) {
        info!(
            "Nodo {}: recibo Ok de nodo {} en elección",
            self.id, id_nodo
        );
        self.esperando_oks.remove(&id_nodo);
        self.en_eleccion = false;
        // Otro nodo mayor responderá o ganará, detenemos la elección propia
    }

    /// Se proclama **líder** del clúster.
    ///
    /// - Actualiza `rol`, `id_lider` y `addr_lider`.
    /// - Designa la réplica (vecino con mayor ID).
    /// - Ajusta heartbeats (el líder no envía heartbeats).
    /// - Broadcast `Coordinador` a todos los vecinos.
    /// - Inicia la recuperación del estado global.
    pub(crate) fn convertirse_en_lider(&mut self, ctx: &mut Context<Self>) {
        info!("Nodo {}: me convierto en líder", self.id);
        self.rol = RolNodo::Lider;
        self.id_lider = Some(self.id);
        self.addr_lider = Some(self.bind_addr.clone());
        self.en_eleccion = false;
        self.esperando_oks.clear();
        self.ajustar_heartbeat(ctx); // líder → no envía heartbeats
        self.ajustar_lock_timeout(ctx); // líder → verifica locks huérfanos

        // designación de réplica (2ndo mayor ID)
        self.id_replica = self.nodos_vecinos.keys().max().copied();
        self.addr_replica = self.id_replica.and_then(|rid| {
            // busco addr de la réplica entre los vecinos
            self.vecinos
                .iter()
                .find(|(nid, _)| *nid == rid)
                .map(|(_, addr)| addr.clone())
        });
        match self.id_replica {
            Some(rid) => info!("Nodo {}: réplica designada -> nodo {}", self.id, rid),
            None => info!("Nodo {}: sin vecinos, sin réplica", self.id),
        }

        // Broadcast Coordinador a todos los vecinos
        let payload = serde_json::to_string(&Coordinador {
            id_lider: self.id,
            addr_tcp: self.bind_addr.clone(),
            id_replica: self.id_replica,
            addr_replica: self.addr_replica.clone(),
        })
        .unwrap_or_default();

        for (nodo_id, handler) in &self.nodos_vecinos {
            info!(
                "Nodo {}: anunciando Coordinador a nodo {}",
                self.id, nodo_id
            );
            handler.do_send(EnviarMensaje {
                tipo: "Coordinador".to_string(),
                contenido: payload.clone(),
                destino: String::new(),
            });
        }

        self.recuperar_estado_global(ctx);
    }

    /// Procesa un mensaje `Coordinador` (anuncio de nuevo líder).
    ///
    /// Actualiza `id_lider`, `addr_lider`, `id_replica`, `addr_replica` y
    /// el `rol` del nodo. Cancela cualquier elección en curso y ajusta
    /// los heartbeats según el nuevo rol.
    pub(crate) fn manejar_coordinador_recibido(
        &mut self,
        ctx: &mut Context<Self>,
        id_lider: u32,
        addr_tcp: String,
        id_replica: Option<u32>,
        addr_replica: Option<String>,
    ) {
        info!(
            "Nodo {}: nuevo coordinador es nodo {} en {} (réplica: {:?})",
            self.id, id_lider, addr_tcp, id_replica
        );
        self.id_lider = Some(id_lider);
        self.addr_lider = Some(addr_tcp);
        self.id_replica = id_replica;
        self.addr_replica = addr_replica;
        self.rol = if id_lider == self.id {
            RolNodo::Lider
        } else {
            RolNodo::Normal
        };
        self.en_eleccion = false;
        self.esperando_oks.clear();
        self.ajustar_heartbeat(ctx); // ajusta heartbeats según nuevo rol
        self.ajustar_lock_timeout(ctx); // ajusta verificación de locks según nuevo rol
    }

    /// Envía un mensaje TCP a un vecino específico por su ID.
    fn enviar_a_vecino(&self, nodo_id: u32, tipo: &str, contenido: &str) {
        if let Some(handler) = self.nodos_vecinos.get(&nodo_id) {
            handler.do_send(EnviarMensaje {
                tipo: tipo.to_string(),
                contenido: contenido.to_string(),
                destino: String::new(),
            });
        }
    }

    /// Inicia la **recuperación del estado global** tras convertirse en líder.
    ///
    /// - Pide el log completo a cada vecino vía `PedirLogCompleto`.
    /// - Configura un timeout (`TIMEOUT_RECOLECCION_LOGS`) para forzar el
    ///   merge si algún vecino no responde.
    /// - Si no hay vecinos, mergea solo el log propio inmediatamente.
    pub(crate) fn recuperar_estado_global(&mut self, ctx: &mut Context<Self>) {
        let gestor_log = if let Some(addr) = &self.gestor_log {
            addr.clone()
        } else {
            warn!(
                "Nodo {}: GestorLog no disponible, recuperación abortada",
                self.id
            );
            return;
        };

        self.logs_recibidos_vecinos.clear();
        self.vecinos_pendientes_log = self.nodos_vecinos.keys().copied().collect();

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
            let gestor_log_clone = gestor_log;
            actix::spawn(async move {
                let log_propio: Vec<EntradaLog> = gestor_log_clone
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
                info!(
                    "Nodo {}: timeout de recolección expirado, forzando merge con lo que hay",
                    act.id
                );
                act.aplicar_merge_logs();
            }
        });

        info!(
            "Nodo {}: esperando {}s para recolectar logs de vecinos",
            self.id,
            TIMEOUT_RECOLECCION_LOGS.as_secs()
        );
    }

    /// Almacena el log recibido de un vecino durante la recuperación.
    ///
    /// Cuando todos los vecinos han respondido (o el timeout expiró), se
    /// dispara el merge de logs.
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
            info!(
                "Nodo {}: todos los logs recibidos, aplicando merge",
                self.id
            );
            self.aplicar_merge_logs();
        }
    }

    /// Aplica el **merge** de los logs recolectados de los vecinos con el
    /// log propio, usando `merge_logs`, y reemplaza el contenido del
    /// `GestorLog` con el resultado.
    pub(crate) fn aplicar_merge_logs(&mut self) {
        let gestor_log = if let Some(addr) = &self.gestor_log {
            addr.clone()
        } else {
            warn!("Nodo {}: GestorLog no disponible al aplicar merge", self.id);
            return;
        };

        let logs_vecinos: Vec<Vec<EntradaLog>> =
            self.logs_recibidos_vecinos.values().cloned().collect();

        if !self.vecinos_pendientes_log.is_empty() {
            warn!(
                "Nodo {}: aplicando merge con timeout — faltan logs de {:?}",
                self.id, self.vecinos_pendientes_log
            );
        }

        self.logs_recibidos_vecinos.clear();
        self.vecinos_pendientes_log.clear();

        actix::spawn(async move {
            let log_propio: Vec<EntradaLog> = gestor_log
                .send(ObtenerLogCompleto)
                .await
                .unwrap_or_default();

            let mut todos = vec![log_propio];
            todos.extend(logs_vecinos);

            let mergeado = merge_logs(todos);
            let n = mergeado.len();
            gestor_log.do_send(ImportarEntradas { entradas: mergeado });
            info!("Recuperación completada: {n} entradas mergeadas");
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_manejar_ok_recibido_elimina_de_espera() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.esperando_oks.insert(2);
        nodo.esperando_oks.insert(3);
        nodo.manejar_ok_recibido(2);
        assert!(!nodo.esperando_oks.contains(&2));
        assert!(nodo.esperando_oks.contains(&3));
    }

    #[test]
    fn test_manejar_ok_recibido_detiene_eleccion() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.en_eleccion = true;
        nodo.manejar_ok_recibido(2);
        assert!(!nodo.en_eleccion);
    }

    #[test]
    fn test_handle_log_completo_de_vecino_almacena_y_saca_de_pendientes() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        // Poner 2 vecinos pendientes para que al recibir uno no se dispare el merge
        nodo.vecinos_pendientes_log.insert(2);
        nodo.vecinos_pendientes_log.insert(3);

        let entradas = vec![EntradaLog {
            operacion_id: "op1".into(),
            tipo: common::types::TipoEvento::Alquiler,
            bici_id: 10,
            usuario_id: 5,
            estacion_id: 3,
            timestamp: 1000,
            monto: None,
        }];

        nodo.handle_log_completo_de_vecino(2, entradas);
        assert!(nodo.logs_recibidos_vecinos.contains_key(&2));
        assert!(!nodo.vecinos_pendientes_log.contains(&2));
    }

    #[test]
    fn test_handle_log_completo_de_vecino_duplicado_ignora() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        // nodo 2 NO está en vecinos_pendientes_log
        let entradas = vec![];
        nodo.handle_log_completo_de_vecino(2, entradas);
        assert!(!nodo.logs_recibidos_vecinos.contains_key(&2));
    }

    #[test]
    fn test_handle_log_completo_trigger_merge_cuando_todos_recibidos() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.vecinos_pendientes_log.insert(2);
        // gestor_log es None → aplicar_merge_logs retorna sin limpiar logs_recibidos_vecinos
        nodo.handle_log_completo_de_vecino(2, vec![]);
        assert!(nodo.vecinos_pendientes_log.is_empty());
        assert!(nodo.logs_recibidos_vecinos.contains_key(&2));
    }

    #[test]
    fn test_aplicar_merge_logs_sin_gestor_log_retorna() {
        let mut nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        // gestor_log es None; no debe panicear
        nodo.aplicar_merge_logs();
    }

    #[test]
    fn test_enviar_a_vecino_sin_vecinos_no_panicea() {
        let nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        nodo.enviar_a_vecino(99, "Test", "{}");
    }
}

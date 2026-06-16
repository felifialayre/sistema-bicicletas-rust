mod actor_impls;
mod logica_negocio;
mod message_handlers;

use actix::{Addr, AsyncContext, Message, SpawnHandle};
use common::types::{EntradaLog, RolNodo};
use log::{info, warn};
use network::{CommunicationHandler, EnviarMensaje};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

pub const T_HEARTBEAT: Duration = Duration::from_secs(1);
pub const T_HEARTBEAT_MAX: Duration = Duration::from_secs(3);
pub const T_LOCK_MAX: Duration = Duration::from_secs(30);
pub const LOCK_TIMEOUT_INTERVAL: Duration = Duration::from_secs(10);
pub const ELECCION_RETRASO_INICIAL_MS: u64 = 50;

use crate::gestor_consultas_app::GestorConsultasApp;
use crate::gestor_lider::GestorLider;
use crate::gestor_log::{GestorLog, ResultadoVerificacionLock, VerificarLockExpirado};
use crate::gestor_registro::GestorRegistro;

/// Mensaje interno para iniciar una elección Bully.
#[derive(Message)]
#[rtype(result = "()")]
pub struct IniciarEleccion;

/// Mensaje interno para notificar la caída de un nodo vecino.
#[derive(Message)]
#[rtype(result = "()")]
#[allow(dead_code)]
pub struct NotificarFalloNodo {
    pub nodo_id: u32,
}

/// Mensaje interno para notificar a una estación que se le otorgó el lock
/// tras el timeout de la estación anterior.
#[derive(Message)]
#[rtype(result = "()")]
pub struct LockOtorgadoPorTimeout {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado: std::collections::HashMap<u32, common::types::EstadoBici>,
}

/// Fachada del nodo coordinador.
///
/// Delega cada tipo de mensaje al sub-actor responsable:
/// - Lock del log → `GestorLog`
/// - Registro de estaciones → `GestorRegistro`
/// - Consultas de app → `GestorConsultasApp`
/// - Liderazgo y Bully → `GestorLider`
pub struct NodoCoordinador {
    /// Identificador único del nodo.
    pub(crate) id: u32,
    /// Dirección TCP donde escucha este nodo.
    pub(crate) bind_addr: String,
    /// Lista de vecinos (id, `addr_tcp`) conocida al arrancar.
    #[allow(dead_code)]
    pub(crate) vecinos: Vec<(u32, String)>,
    /// Mapa de vecinos con conexión TCP activa.
    pub(crate) nodos_vecinos: HashMap<u32, Addr<CommunicationHandler>>,
    /// Rol actual dentro del clúster.
    pub(crate) rol: RolNodo,
    /// ID del líder actual (si se conoce).
    pub(crate) id_lider: Option<u32>,
    /// Dirección TCP del líder actual.
    pub(crate) addr_lider: Option<String>,
    /// ID del nodo réplica designado por el líder (mayor ID vecino vivo).
    pub(crate) id_replica: Option<u32>,
    /// Dirección TCP del nodo réplica designado.
    pub(crate) addr_replica: Option<String>,
    /// Dirección del sub-actor `GestorLog`.
    pub(crate) gestor_log: Option<Addr<GestorLog>>,
    /// Dirección del sub-actor `GestorRegistro`.
    pub(crate) gestor_registro: Option<Addr<GestorRegistro>>,
    /// Dirección del sub-actor `GestorConsultasApp`.
    pub(crate) gestor_consultas_app: Option<Addr<GestorConsultasApp>>,
    /// Dirección del sub-actor `GestorLider`.
    pub(crate) gestor_lider: Option<Addr<GestorLider>>,
    /// Indica si el nodo está participando en una elección Bully.
    pub(crate) en_eleccion: bool,

    /// Logs completos recibidos de cada vecino durante la recuperación post-Bully.
    pub(crate) logs_recibidos_vecinos: HashMap<u32, Vec<EntradaLog>>,
    /// IDs de vecinos que aún no han respondido con su log.
    pub(crate) vecinos_pendientes_log: HashSet<u32>,
    /// Vecinos a los que se envió Eleccion y se espera Ok (Bully).
    pub(crate) esperando_oks: HashSet<u32>,
    /// Mapping from TCP handler → station_id for connected stations.
    pub(crate) estaciones_conectadas: HashMap<Addr<CommunicationHandler>, u32>,

    /// Handle del intervalo de heartbeat (para cancelarlo).
    heartbeat_handle: Option<SpawnHandle>,
    /// Handle del intervalo de verificación de locks huérfanos.
    lock_timeout_handle: Option<SpawnHandle>,
    /// Última vez que se recibió un Pong del líder.
    ultimo_pong: Instant,
}

impl NodoCoordinador {
    /// Crea un nuevo `NodoCoordinador` sin sub-actores.
    ///
    /// # Arguments
    /// - `id`: identificador único del nodo.
    /// - `bind_addr`: dirección TCP de escucha.
    /// - `vecinos`: pares `(id, addr_tcp)` del resto del clúster.
    pub fn new(id: u32, bind_addr: String, vecinos: Vec<(u32, String)>) -> Self {
        // Pre-inicializar líder como el nodo con ID más alto del clúster.
        // El algoritmo Bully elegirá al mismo nodo, y así las consultas
        // "QuienEsLider" responden correctamente antes de que Bully termine.
        let max_id = vecinos
            .iter()
            .map(|(nid, _)| *nid)
            .max()
            .map_or(id, |max| std::cmp::max(id, max));
        let max_addr = if max_id == id {
            bind_addr.clone()
        } else {
            match vecinos.iter().find(|(nid, _)| *nid == max_id) {
                Some((_, addr)) => addr.clone(),
                None => bind_addr.clone(),
            }
        };

        Self {
            id,
            bind_addr,
            vecinos,
            nodos_vecinos: HashMap::new(),
            rol: RolNodo::Normal,
            id_lider: Some(max_id),
            addr_lider: Some(max_addr),
            id_replica: None,
            addr_replica: None,
            gestor_log: None,
            gestor_registro: None,
            gestor_consultas_app: None,
            gestor_lider: None,
            en_eleccion: false,
            logs_recibidos_vecinos: HashMap::new(),
            vecinos_pendientes_log: HashSet::new(),
            esperando_oks: HashSet::new(),
            estaciones_conectadas: HashMap::new(),
            heartbeat_handle: None,
            lock_timeout_handle: None,
            ultimo_pong: Instant::now(),
        }
    }

    /// Configura los cuatro sub-actores después de crearlos.
    pub fn set_sub_actores(
        &mut self,
        gestor_log: Addr<GestorLog>,
        gestor_registro: Addr<GestorRegistro>,
        gestor_consultas_app: Addr<GestorConsultasApp>,
        gestor_lider: Addr<GestorLider>,
    ) {
        self.gestor_log = Some(gestor_log);
        self.gestor_registro = Some(gestor_registro);
        self.gestor_consultas_app = Some(gestor_consultas_app);
        self.gestor_lider = Some(gestor_lider);
    }

    /// Registra un vecino con conexión TCP activa.
    pub fn agregar_vecino(&mut self, nodo_id: u32, handler: Addr<CommunicationHandler>) {
        info!(
            "NodoCoordinador {}: registrando vecino {}",
            self.id, nodo_id
        );
        self.nodos_vecinos.insert(nodo_id, handler);
    }

    /// Inicia o detiene el heartbeat periódico según el rol actual.
    pub(crate) fn ajustar_heartbeat(&mut self, ctx: &mut actix::Context<Self>) {
        // Cancelar heartbeat anterior si existe
        if let Some(handle) = self.heartbeat_handle.take() {
            ctx.cancel_future(handle);
        }
        // Solo los no-líderes envían heartbeats al líder
        if self.rol == RolNodo::Lider {
            info!("Nodo {}: soy líder, sin heartbeats salientes", self.id);
            return;
        }
        let id = self.id;
        info!("Nodo {id}: iniciando heartbeats al líder cada {T_HEARTBEAT:?}");
        self.ultimo_pong = Instant::now();
        let handle = ctx.run_interval(
            T_HEARTBEAT,
            move |act: &mut Self, ctx: &mut actix::Context<Self>| {
                // Enviar Ping al líder
                if let Some(lider_id) = act.id_lider
                    && let Some(handler) = act.nodos_vecinos.get(&lider_id)
                {
                    handler.do_send(EnviarMensaje {
                        tipo: "Ping".to_string(),
                        contenido: serde_json::json!({"id": id}).to_string(),
                        destino: String::new(),
                    });
                }
                // Verificar timeout del último Pong
                if act.ultimo_pong.elapsed() > T_HEARTBEAT_MAX && !act.en_eleccion {
                    warn!("Nodo {id}: heartbeat timeout — líder no responde, iniciando elección");
                    ctx.notify_later(
                        IniciarEleccion,
                        Duration::from_millis(ELECCION_RETRASO_INICIAL_MS),
                    );
                    act.ajustar_heartbeat(ctx);
                }
            },
        );
        self.heartbeat_handle = Some(handle);
    }

    pub(crate) fn ajustar_lock_timeout(&mut self, ctx: &mut actix::Context<Self>) {
        if let Some(handle) = self.lock_timeout_handle.take() {
            ctx.cancel_future(handle);
        }
        if self.rol != RolNodo::Lider {
            return;
        }
        info!(
            "Nodo {}: iniciando verificación de locks huérfanos cada {:?}",
            self.id, LOCK_TIMEOUT_INTERVAL
        );
        let id = self.id;
        let handle = ctx.run_interval(LOCK_TIMEOUT_INTERVAL, move |act, ctx| {
            if act.rol != RolNodo::Lider {
                return;
            }
            let Some(ref gestor_log) = act.gestor_log else {
                return;
            };
            let addr = ctx.address();
            let gestor_log = gestor_log.clone();
            actix::spawn(async move {
                match gestor_log
                    .send(VerificarLockExpirado {
                        timeout_segundos: T_LOCK_MAX.as_secs(),
                    })
                    .await
                {
                    Ok(ResultadoVerificacionLock::ExpiradoConSiguiente {
                        estacion_id,
                        operacion_id,
                        estado,
                    }) => {
                        info!("Nodo {id}: lock expirado, notificando a estación {estacion_id}");
                        addr.do_send(LockOtorgadoPorTimeout {
                            estacion_id,
                            operacion_id,
                            estado,
                        });
                    }
                    Ok(ResultadoVerificacionLock::ExpiradoSinCola) => {
                        info!("Nodo {id}: lock expirado, cola vacía, lock liberado");
                    }
                    _ => {}
                }
            });
        });
        self.lock_timeout_handle = Some(handle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_asigna_id_y_bind_addr() {
        let nodo = NodoCoordinador::new(7, "127.0.0.1:7000".into(), vec![]);
        assert_eq!(nodo.id, 7);
        assert_eq!(nodo.bind_addr, "127.0.0.1:7000");
    }

    #[test]
    fn test_new_rol_normal() {
        let nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        assert_eq!(nodo.rol, RolNodo::Normal);
    }

    #[test]
    fn test_new_lider_es_self_cuando_no_hay_vecinos() {
        let nodo = NodoCoordinador::new(1, "addr1".into(), vec![]);
        assert_eq!(nodo.id_lider, Some(1));
        assert_eq!(nodo.addr_lider, Some("addr1".into()));
    }

    #[test]
    fn test_new_lider_es_vecino_con_mayor_id() {
        let nodo = NodoCoordinador::new(
            1,
            "addr1".into(),
            vec![(3, "addr3".into()), (2, "addr2".into())],
        );
        assert_eq!(nodo.id_lider, Some(3));
        assert_eq!(nodo.addr_lider, Some("addr3".into()));
    }

    #[test]
    fn test_new_lider_es_propio_id_si_soy_el_mayor() {
        let nodo = NodoCoordinador::new(
            5,
            "addr5".into(),
            vec![(3, "addr3".into())],
        );
        assert_eq!(nodo.id_lider, Some(5));
        assert_eq!(nodo.addr_lider, Some("addr5".into()));
    }

    #[test]
    fn test_new_en_eleccion_false() {
        let nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        assert!(!nodo.en_eleccion);
    }

    #[test]
    fn test_new_sub_actores_none() {
        let nodo = NodoCoordinador::new(1, "addr".into(), vec![]);
        assert!(nodo.gestor_log.is_none());
        assert!(nodo.gestor_registro.is_none());
        assert!(nodo.gestor_consultas_app.is_none());
        assert!(nodo.gestor_lider.is_none());
    }
}

use actix::{Actor, Context, Handler, Message, MessageResult};
use common::{
    timestamp_secs,
    types::{EntradaLog, EstadoBici, EstadoBicicleta, LockHolder, TipoEvento},
};
use log::info;
use std::collections::{HashMap, VecDeque};

use crate::persistencia::Persistencia;

/// Resultado de una solicitud de otorgamiento de lock.
#[derive(Debug, Clone)]
pub enum ResultadoOtorgar {
    /// Lock otorgado, incluye el snapshot actual del estado de bicicletas.
    Otorgado(HashMap<u32, EstadoBici>),
    /// Lock ocupado, la solicitud fue encolada.
    Encolado,
}

/// Resultado de una liberación de lock.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum ResultadoLiberacion {
    /// Lock liberado. Si hay un `Some`, se otorgó automáticamente al siguiente
    /// en la cola: `(estacion_id, operacion_id, snapshot)`.
    Liberado(Option<(u32, String, HashMap<u32, EstadoBici>)>),
    /// La liberación fue ignorada (`operacion_id` no coincidía con el holder).
    Ignorado,
}

/// Solicitud de otorgamiento del lock del log.
#[derive(Message)]
#[rtype(result = "ResultadoOtorgar")]
pub struct OtorgarLock {
    pub estacion_id: u32,
    pub operacion_id: String,
}

/// Solicitud de liberación del lock con el estado actualizado y la nueva entrada.
#[derive(Message)]
#[rtype(result = "ResultadoLiberacion")]
pub struct ProcesarLiberacion {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

/// Solicitud para obtener todas las entradas del log persistido.
#[derive(Message)]
#[rtype(result = "Vec<EntradaLog>")]
pub struct ObtenerLogCompleto;

/// Solicitud para importar entradas de log (post-merge en elección Bully).
#[derive(Message)]
#[rtype(result = "()")]
pub struct ImportarEntradas {
    pub entradas: Vec<EntradaLog>,
}

/// Solicitud para forzar la liberación del lock (cuando una estación cae).
#[derive(Message)]
#[rtype(result = "ResultadoVerificacionLock")]
pub struct ForzarLiberacion {
    pub estacion_id: u32,
}

/// Resultado de la verificación de lock expirado por timeout.
#[derive(Debug, Clone)]
pub enum ResultadoVerificacionLock {
    /// El lock sigue vigente (no ha expirado).
    Vigente,
    /// El lock expiró y no había cola, queda libre.
    ExpiradoSinCola,
    /// El lock expiró y se otorgó automáticamente al siguiente en cola.
    ExpiradoConSiguiente {
        estacion_id: u32,
        operacion_id: String,
        estado: HashMap<u32, EstadoBici>,
    },
}

/// Verifica si el lock actual ha expirado por timeout.
/// El líder invoca esto periódicamente para detectar estaciones
/// que cayeron mientras sostenían el lock.
#[derive(Message)]
#[rtype(result = "ResultadoVerificacionLock")]
pub struct VerificarLockExpirado {
    pub timeout_segundos: u64,
}

/// Sub-actor del `NodoCoordinador` responsable del lock distribuido
/// y del log global de operaciones.
///
/// Mantiene:
/// - `log_operaciones`: historial completo de eventos.
/// - `estado_bicicletas`: snapshot derivado del log.
/// - `lock_holder`: estación que posee el lock (o `None`).
/// - `cola_espera`: FIFO de estaciones esperando el lock.
/// - `persistencia`: escritura a disco JSONL idempotente.
pub struct GestorLog {
    pub(crate) log_operaciones: Vec<EntradaLog>,
    pub(crate) estado_bicicletas: HashMap<u32, EstadoBici>,
    pub(crate) lock_holder: Option<LockHolder>,
    pub(crate) cola_espera: VecDeque<(u32, String)>,
    pub(crate) persistencia: Persistencia,
}

impl GestorLog {
    /// Crea un nuevo `GestorLog` con un estado vacío.
    ///
    /// # Arguments
    /// - `persistencia`: instancia de `Persistencia` para escritura a disco.
    pub fn new(persistencia: Persistencia) -> Self {
        Self {
            log_operaciones: Vec::new(),
            estado_bicicletas: HashMap::new(),
            lock_holder: None,
            cola_espera: VecDeque::new(),
            persistencia,
        }
    }

    /// Otorga el lock a una estación, registrando el timestamp y devolviendo
    /// el snapshot actual del estado de bicicletas.
    fn otorgar_a(&mut self, estacion_id: u32, operacion_id: String) -> HashMap<u32, EstadoBici> {
        self.lock_holder = Some(LockHolder {
            estacion_id,
            operacion_id,
            timestamp_otorgado: timestamp_secs(),
        });
        self.estado_bicicletas.clone()
    }

    /// Reconstruye el `estado_bicicletas` a partir del `log_operaciones`.
    ///
    /// Se usa después de importar entradas vía `ImportarEntradas`.
    fn reconstruir_estado(&mut self) {
        self.estado_bicicletas.clear();
        for entrada in &self.log_operaciones {
            match entrada.tipo {
                TipoEvento::Alquiler => {
                    self.estado_bicicletas.insert(
                        entrada.bici_id,
                        EstadoBici {
                            bici_id: entrada.bici_id,
                            estado: EstadoBicicleta::Alquilada,
                            ultima_estacion_conocida: entrada.estacion_id,
                            usuario_actual: Some(entrada.usuario_id),
                            timestamp_ultimo_evento: entrada.timestamp,
                        },
                    );
                }
                TipoEvento::Devolucion => {
                    self.estado_bicicletas.insert(
                        entrada.bici_id,
                        EstadoBici {
                            bici_id: entrada.bici_id,
                            estado: EstadoBicicleta::Disponible,
                            ultima_estacion_conocida: entrada.estacion_id,
                            usuario_actual: None,
                            timestamp_ultimo_evento: entrada.timestamp,
                        },
                    );
                }
                TipoEvento::RoboDetectado => {
                    if let Some(bici) = self.estado_bicicletas.get_mut(&entrada.bici_id) {
                        bici.estado = EstadoBicicleta::PosibleRobo;
                        bici.timestamp_ultimo_evento = entrada.timestamp;
                    }
                }
            }
        }
    }
}

impl Actor for GestorLog {
    type Context = Context<Self>;
}

/// Otorga el lock si está libre, o encola la solicitud si está ocupado.
impl Handler<OtorgarLock> for GestorLog {
    type Result = MessageResult<OtorgarLock>;

    fn handle(&mut self, msg: OtorgarLock, _: &mut Context<Self>) -> Self::Result {
        if self.lock_holder.is_some() {
            info!(
                "GestorLog: lock ocupado, encolando estación {} (op {})",
                msg.estacion_id, msg.operacion_id
            );
            self.cola_espera
                .push_back((msg.estacion_id, msg.operacion_id));
            MessageResult(ResultadoOtorgar::Encolado)
        } else {
            info!(
                "GestorLog: lock otorgado a estación {} (op {})",
                msg.estacion_id, msg.operacion_id
            );
            MessageResult(ResultadoOtorgar::Otorgado(
                self.otorgar_a(msg.estacion_id, msg.operacion_id),
            ))
        }
    }
}

/// Procesa la liberación del lock: actualiza estado, persiste y otorga
/// al siguiente en la cola si lo hay.
impl Handler<ProcesarLiberacion> for GestorLog {
    type Result = MessageResult<ProcesarLiberacion>;

    fn handle(&mut self, msg: ProcesarLiberacion, _: &mut Context<Self>) -> Self::Result {
        match &self.lock_holder {
            Some(holder)
                if holder.estacion_id == msg.estacion_id
                    && holder.operacion_id == msg.operacion_id => {}
            _ => return MessageResult(ResultadoLiberacion::Ignorado),
        }
        self.estado_bicicletas = msg.estado_actualizado;

        if let Err(e) = &self.persistencia.registrar_entrada(&msg.nueva_entrada) {
            log::error!("Error persistiendo entrada: {e}");
        }

        self.log_operaciones.push(msg.nueva_entrada.clone());
        info!(
            "GestorLog: lock liberado por estación {} (op {}), evento {:?}, bici {}",
            msg.estacion_id, msg.operacion_id, msg.nueva_entrada.tipo, msg.nueva_entrada.bici_id
        );

        match self.cola_espera.pop_front() {
            None => {
                self.lock_holder = None;
                info!("GestorLog: cola vacía, lock libre");
                MessageResult(ResultadoLiberacion::Liberado(None))
            }
            Some((estacion_id, operacion_id)) => {
                let snapshot = self.otorgar_a(estacion_id, operacion_id.clone());
                info!(
                    "GestorLog: otorgando lock al siguiente en cola: estación {estacion_id} (op {operacion_id})"
                );
                MessageResult(ResultadoLiberacion::Liberado(Some((
                    estacion_id,
                    operacion_id,
                    snapshot,
                ))))
            }
        }
    }
}

/// Devuelve todas las entradas del log persistido en disco.
impl Handler<ObtenerLogCompleto> for GestorLog {
    type Result = MessageResult<ObtenerLogCompleto>;

    fn handle(&mut self, _msg: ObtenerLogCompleto, _: &mut Context<Self>) -> Self::Result {
        MessageResult(self.persistencia.leer_todas())
    }
}

/// Importa entradas de log desde otro nodo (post-Bully) y reconstruye
/// el estado de bicicletas. Es idempotente por `operacion_id`.
impl Handler<ImportarEntradas> for GestorLog {
    type Result = ();

    fn handle(&mut self, msg: ImportarEntradas, _: &mut Context<Self>) {
        for entrada in msg.entradas {
            if !self.persistencia.esta_procesado(&entrada.operacion_id) {
                match self.persistencia.registrar_entrada(&entrada) {
                    Ok(()) => self.log_operaciones.push(entrada),
                    Err(e) => log::error!("Error importando entrada: {e}"),
                }
            }
        }
        self.reconstruir_estado();
    }
}

/// Fuerza la liberación del lock si la estación indicada lo posee.
/// Se usa cuando una estación cae y nunca libera el lock.
/// Libera el lock, remueve las entradas en cola de la estación caída,
/// y auto-otorga al siguiente en cola si lo hay.
impl Handler<ForzarLiberacion> for GestorLog {
    type Result = MessageResult<ForzarLiberacion>;

    fn handle(&mut self, msg: ForzarLiberacion, _: &mut Context<Self>) -> Self::Result {
        match &self.lock_holder {
            Some(holder) if holder.estacion_id == msg.estacion_id => {
                info!(
                    "GestorLog: forzando liberación de lock de estación {} (op {})",
                    msg.estacion_id, holder.operacion_id
                );
                self.lock_holder = None;
            }
            _ => {
                info!(
                    "GestorLog: estación {} no posee el lock, ignorando liberación forzada",
                    msg.estacion_id
                );
                return MessageResult(ResultadoVerificacionLock::Vigente);
            }
        }

        let prev_len = self.cola_espera.len();
        self.cola_espera.retain(|(eid, _)| *eid != msg.estacion_id);
        let removidas = prev_len - self.cola_espera.len();
        info!(
            "GestorLog: lock libre tras liberación forzada (removidas {removidas} entradas de estación {} de la cola)",
            msg.estacion_id
        );

        match self.cola_espera.pop_front() {
            None => {
                info!("GestorLog: cola vacía tras liberación forzada, lock libre");
                MessageResult(ResultadoVerificacionLock::ExpiradoSinCola)
            }
            Some((estacion_id, operacion_id)) => {
                let estado = self.otorgar_a(estacion_id, operacion_id.clone());
                info!(
                    "GestorLog: liberación forzada — otorgando lock al siguiente: estación {estacion_id} (op {operacion_id})"
                );
                MessageResult(ResultadoVerificacionLock::ExpiradoConSiguiente {
                    estacion_id,
                    operacion_id,
                    estado,
                })
            }
        }
    }
}

/// Verifica si el lock ha expirado por timeout y lo libera automáticamente.
impl Handler<VerificarLockExpirado> for GestorLog {
    type Result = MessageResult<VerificarLockExpirado>;

    fn handle(&mut self, msg: VerificarLockExpirado, _: &mut Context<Self>) -> Self::Result {
        let Some(holder) = &self.lock_holder else {
            return MessageResult(ResultadoVerificacionLock::Vigente);
        };

        let ahora = timestamp_secs();
        if ahora <= holder.timestamp_otorgado + msg.timeout_segundos {
            return MessageResult(ResultadoVerificacionLock::Vigente);
        }

        info!(
            "GestorLog: lock expirado por timeout — estación {} (op {}) lleva más de {}s con el lock",
            holder.estacion_id, holder.operacion_id, msg.timeout_segundos
        );

        match self.cola_espera.pop_front() {
            None => {
                self.lock_holder = None;
                info!("GestorLog: lock liberado por timeout, cola vacía");
                MessageResult(ResultadoVerificacionLock::ExpiradoSinCola)
            }
            Some((estacion_id, operacion_id)) => {
                let estado = self.otorgar_a(estacion_id, operacion_id.clone());
                info!(
                    "GestorLog: lock liberado por timeout, otorgado al siguiente: estación {estacion_id} (op {operacion_id})"
                );
                MessageResult(ResultadoVerificacionLock::ExpiradoConSiguiente {
                    estacion_id,
                    operacion_id,
                    estado,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;
    use common::types::TipoEvento;

    fn nuevo_gestor(nodo_id: u32) -> GestorLog {
        let _ = std::fs::remove_file(format!("log_coordinador_{nodo_id}.jsonl"));
        GestorLog::new(Persistencia::new(nodo_id).unwrap())
    }

    fn entrada_dummy(operacion_id: &str) -> EntradaLog {
        EntradaLog {
            operacion_id: operacion_id.to_string(),
            tipo: TipoEvento::Alquiler,
            bici_id: 1,
            usuario_id: 1,
            estacion_id: 1,
            timestamp: 0,
            monto: None,
        }
    }

    #[actix_rt::test]
    async fn otorga_si_esta_libre() {
        let gestor = nuevo_gestor(9001).start();
        let res = gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoOtorgar::Otorgado(_)));
    }

    #[actix_rt::test]
    async fn encola_si_ya_esta_tomado() {
        let gestor = nuevo_gestor(9002).start();
        gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        let res = gestor
            .send(OtorgarLock {
                estacion_id: 2,
                operacion_id: "op2".into(),
            })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoOtorgar::Encolado));
    }

    #[actix_rt::test]
    async fn liberar_sin_cola_deja_lock_libre() {
        let gestor = nuevo_gestor(9003).start();
        gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        let res = gestor
            .send(ProcesarLiberacion {
                estacion_id: 1,
                operacion_id: "op1".into(),
                estado_actualizado: HashMap::new(),
                nueva_entrada: entrada_dummy("op1"),
            })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoLiberacion::Liberado(None)));
    }

    #[actix_rt::test]
    async fn liberar_con_cola_otorga_al_siguiente() {
        let gestor = nuevo_gestor(9004).start();
        gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        gestor
            .send(OtorgarLock {
                estacion_id: 2,
                operacion_id: "op2".into(),
            })
            .await
            .unwrap();
        let res = gestor
            .send(ProcesarLiberacion {
                estacion_id: 1,
                operacion_id: "op1".into(),
                estado_actualizado: HashMap::new(),
                nueva_entrada: entrada_dummy("op1"),
            })
            .await
            .unwrap();
        match res {
            ResultadoLiberacion::Liberado(Some((id, _, _))) => assert_eq!(id, 2),
            otro => panic!("esperaba otorgar a la estación 2, obtuve {otro:?}"),
        }
    }

    #[actix_rt::test]
    async fn liberacion_huerfana_se_ignora() {
        let gestor = nuevo_gestor(9005).start();
        gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op1".into(),
            })
            .await
            .unwrap();
        let res = gestor
            .send(ProcesarLiberacion {
                estacion_id: 1,
                operacion_id: "op-equivocada".into(),
                estado_actualizado: HashMap::new(),
                nueva_entrada: entrada_dummy("op-equivocada"),
            })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoLiberacion::Ignorado));
    }

    #[actix_rt::test]
    async fn importar_entradas_reconstruye_estado() {
        let gestor = nuevo_gestor(9006).start();

        let alquiler = EntradaLog {
            operacion_id: "alq-1".into(),
            tipo: TipoEvento::Alquiler,
            bici_id: 10,
            usuario_id: 1,
            estacion_id: 1,
            timestamp: 1000,
            monto: None,
        };
        let devolucion = EntradaLog {
            operacion_id: "dev-1".into(),
            tipo: TipoEvento::Devolucion,
            bici_id: 10,
            usuario_id: 1,
            estacion_id: 2,
            timestamp: 2000,
            monto: Some(5.0),
        };

        gestor
            .send(ImportarEntradas {
                entradas: vec![alquiler, devolucion],
            })
            .await
            .unwrap();

        let log = gestor.send(ObtenerLogCompleto).await.unwrap();
        assert_eq!(log.len(), 2);

        let res = gestor
            .send(OtorgarLock {
                estacion_id: 1,
                operacion_id: "op-check".into(),
            })
            .await
            .unwrap();
        match res {
            ResultadoOtorgar::Otorgado(estado) => {
                let bici = estado.get(&10).unwrap();
                assert!(matches!(bici.estado, EstadoBicicleta::Disponible));
                assert_eq!(bici.usuario_actual, None);
            }
            ResultadoOtorgar::Encolado => panic!("esperaba Otorgado"),
        }
    }

    #[actix_rt::test]
    async fn importar_entradas_idempotente() {
        let gestor = nuevo_gestor(9007).start();

        let entrada = entrada_dummy("dup-op");
        gestor
            .send(ImportarEntradas {
                entradas: vec![entrada.clone()],
            })
            .await
            .unwrap();
        gestor
            .send(ImportarEntradas {
                entradas: vec![entrada],
            })
            .await
            .unwrap();

        let log = gestor.send(ObtenerLogCompleto).await.unwrap();
        assert_eq!(log.len(), 1);
    }
}

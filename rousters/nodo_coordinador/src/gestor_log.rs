use actix::{Actor, Context, Handler, Message, MessageResult};
use common::{timestamp_secs, EntradaLog, EstadoBici, LockHolder};
use std::collections::{HashMap, VecDeque};

use crate::persistencia::Persistencia;

#[derive(Debug, Clone)]
pub enum ResultadoOtorgar {
    Otorgado(HashMap<u32, EstadoBici>),
    Encolado,
}

#[derive(Debug, Clone)]
pub enum ResultadoLiberacion {
    Liberado(Option<(u32, HashMap<u32, EstadoBici>)>),
    Ignorado,
}

#[derive(Message)]
#[rtype(result = "ResultadoOtorgar")]
pub struct OtorgarLock {
    pub estacion_id: u32,
    pub operacion_id: String,
}

#[derive(Message)]
#[rtype(result = "ResultadoLiberacion")]
pub struct ProcesarLiberacion {
    pub estacion_id: u32,
    pub operacion_id: String,
    pub estado_actualizado: HashMap<u32, EstadoBici>,
    pub nueva_entrada: EntradaLog,
}

pub struct GestorLog {
    pub(crate) log_operaciones: Vec<EntradaLog>,
    pub(crate) estado_bicicletas: HashMap<u32, EstadoBici>,
    pub(crate) lock_holder: Option<LockHolder>,
    pub(crate) cola_espera: VecDeque<(u32, String)>,
    pub(crate) persistencia: Persistencia,
}

impl GestorLog {
    pub fn new(persistencia: Persistencia) -> Self {
        Self {
            log_operaciones: Vec::new(),
            estado_bicicletas: HashMap::new(),
            lock_holder: None,
            cola_espera: VecDeque::new(),
            persistencia,
        }
    }

    fn otorgar_a(&mut self, estacion_id: u32, operacion_id: String) -> HashMap<u32, EstadoBici> {
        self.lock_holder = Some(LockHolder {
            estacion_id,
            operacion_id,
            timestamp_otorgado: timestamp_secs(),
        });
        self.estado_bicicletas.clone()
    }

}

impl Actor for GestorLog {
    type Context = Context<Self>;
}

impl Handler<OtorgarLock> for GestorLog {
    type Result = MessageResult<OtorgarLock>;

    fn handle(&mut self, msg: OtorgarLock, _: &mut Context<Self>) -> Self::Result {
        if self.lock_holder.is_some() {
            self.cola_espera.push_back((msg.estacion_id, msg.operacion_id));
            MessageResult(ResultadoOtorgar::Encolado)
        } else {
            MessageResult(ResultadoOtorgar::Otorgado(self.otorgar_a(msg.estacion_id, msg.operacion_id)))
        }
    }
}

impl Handler<ProcesarLiberacion> for GestorLog {
    type Result = MessageResult<ProcesarLiberacion>;

    fn handle(&mut self, msg: ProcesarLiberacion, _: &mut Context<Self>) -> Self::Result {
        match &self.lock_holder {
            Some(holder) if holder.estacion_id == msg.estacion_id && holder.operacion_id == msg.operacion_id => {}
            _ => return MessageResult(ResultadoLiberacion::Ignorado),
        }
        self.estado_bicicletas = msg.estado_actualizado;

        match &self.persistencia.registrar_entrada(&msg.nueva_entrada){
            Err(e) => log::error!("Error persistiendo entrada: {}", e),
            Ok(()) => {}
        }

        self.log_operaciones.push(msg.nueva_entrada);

        match self.cola_espera.pop_front(){
            None => {
                self.lock_holder = None;
                MessageResult(ResultadoLiberacion::Liberado(None))
            }
            Some((estacion_id, operacion_id)) => {
                let snapshot = self.otorgar_a(estacion_id, operacion_id.clone());
                MessageResult(ResultadoLiberacion::Liberado(Some((estacion_id, snapshot))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;
    use common::TipoEvento;

    fn nuevo_gestor(nodo_id: u32) -> GestorLog {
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
            .send(OtorgarLock { estacion_id: 1, operacion_id: "op1".into() })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoOtorgar::Otorgado(_)));
    }

    #[actix_rt::test]
    async fn encola_si_ya_esta_tomado() {
        let gestor = nuevo_gestor(9002).start();
        gestor
            .send(OtorgarLock { estacion_id: 1, operacion_id: "op1".into() })
            .await
            .unwrap();
        let res = gestor
            .send(OtorgarLock { estacion_id: 2, operacion_id: "op2".into() })
            .await
            .unwrap();
        assert!(matches!(res, ResultadoOtorgar::Encolado));
    }

    #[actix_rt::test]
    async fn liberar_sin_cola_deja_lock_libre() {
        let gestor = nuevo_gestor(9003).start();
        gestor
            .send(OtorgarLock { estacion_id: 1, operacion_id: "op1".into() })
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
            .send(OtorgarLock { estacion_id: 1, operacion_id: "op1".into() })
            .await
            .unwrap();
        gestor
            .send(OtorgarLock { estacion_id: 2, operacion_id: "op2".into() })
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
            ResultadoLiberacion::Liberado(Some((id, _))) => assert_eq!(id, 2),
            otro => panic!("esperaba otorgar a la estación 2, obtuve {:?}", otro),
        }
    }

    #[actix_rt::test]
    async fn liberacion_huerfana_se_ignora() {
        let gestor = nuevo_gestor(9005).start();
        gestor
            .send(OtorgarLock { estacion_id: 1, operacion_id: "op1".into() })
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
}
use actix::{Actor, Context, Handler, Message, MessageResult};
use common::{
    messages::{ConsultarDisponibilidadCercana, RespuestaDisponibilidadCercana},
    types::{Coordenadas, EstadoSlotsEstacion, InfoEstacionDisponibilidad, InfoEstacionRegistrada},
};
use log::info;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Solicitud para registrar una estación en el coordinador.
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarEstacion {
    pub estacion_id: u32,
    pub coordenadas: Coordenadas,
    pub addr_tcp: String,
}

/// Solicitud para actualizar el estado cacheado de los slots de una estación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstado {
    pub estacion_id: u32,
    pub slots_libres: u32,
    pub slots_ocupados: u32,
    pub timestamp: u64,
}

/// Snapshot completo del registro. Sirve como resultado de `ObtenerRegistro`
/// y como payload que el líder replica a la réplica vía el mensaje TCP
/// `SyncRegistro`.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct SincronizarRegistro {
    pub estaciones_registradas: HashMap<u32, InfoEstacionRegistrada>,
    pub cache_estado_estaciones: HashMap<u32, EstadoSlotsEstacion>,
}

/// Pide el snapshot completo del registro (el líder lo usa para replicarlo).
#[derive(Message)]
#[rtype(result = "SincronizarRegistro")]
pub struct ObtenerRegistro;

/// Sub-actor del `NodoCoordinador` responsable del registro de estaciones
/// y del caché de estado de slots.
///
/// Mantiene:
/// - `estaciones_registradas`: mapa de estaciones conocidas con sus coordenadas.
/// - `cache_estado_estaciones`: caché del último estado reportado por cada estación.
/// - Búsqueda de estaciones cercanas por distancia (fórmula de Haversine).
#[allow(dead_code)]
pub struct GestorRegistro {
    pub(crate) estaciones_registradas: HashMap<u32, InfoEstacionRegistrada>,
    pub(crate) cache_estado_estaciones: HashMap<u32, EstadoSlotsEstacion>,
    pub(crate) radio_vecindad_km: f64,
}

impl GestorRegistro {
    /// Crea un nuevo `GestorRegistro`.
    ///
    /// # Arguments
    /// - `radio_vecindad_km`: radio en kilómetros para considerar dos estaciones vecinas.
    pub fn new(radio_vecindad_km: f64) -> Self {
        Self {
            estaciones_registradas: HashMap::new(),
            cache_estado_estaciones: HashMap::new(),
            radio_vecindad_km,
        }
    }

    /// Busca estaciones registradas dentro de un radio de coordenadas dado.
    ///
    /// Usa la fórmula de Haversine para calcular distancias.
    /// El resultado incluye la disponibilidad cacheada de cada estación.
    ///
    /// # Arguments
    /// - `coords_usuario`: coordenadas del punto de referencia.
    /// - `radio_km`: radio máximo de búsqueda en kilómetros.
    ///
    /// # Returns
    /// - `Vec<InfoEstacionDisponibilidad>`: estaciones dentro del radio.
    pub fn buscar_estaciones_cercanas(
        &self,
        coords_usuario: &Coordenadas,
        radio_km: f64,
    ) -> Vec<InfoEstacionDisponibilidad> {
        let mut estaciones_cercanas: Vec<(f64, InfoEstacionDisponibilidad)> = Vec::new();

        for estacion in self.estaciones_registradas.values() {
            let distancia = calcular_distancia(coords_usuario, &estacion.coordenadas);

            if distancia <= radio_km {
                let (slots_libres, slots_ocupados) = self
                    .cache_estado_estaciones
                    .get(&estacion.estacion_id)
                    .map_or((0, 0), |estado| {
                        (estado.slots_libres, estado.slots_ocupados)
                    });

                estaciones_cercanas.push((
                    distancia,
                    InfoEstacionDisponibilidad {
                        estacion_id: estacion.estacion_id,
                        coordenadas: estacion.coordenadas.clone(),
                        addr_tcp: estacion.addr_tcp.clone(),
                        slots_libres,
                        slots_ocupados,
                    },
                ));
            }
        }

        estaciones_cercanas.sort_by(|a, b| {
            a.0.partial_cmp(&b.0)
                .map_or(std::cmp::Ordering::Equal, |ord| ord)
        });
        estaciones_cercanas
            .into_iter()
            .map(|(_, est)| est)
            .collect()
    }
}

impl Actor for GestorRegistro {
    type Context = Context<Self>;
}

/// Calcula la distancia en kilómetros entre dos coordenadas usando la
/// fórmula de Haversine.
fn calcular_distancia(c1: &Coordenadas, c2: &Coordenadas) -> f64 {
    let radio_tierra_km = 6371.0;
    let d_lat = (c2.latitud - c1.latitud).to_radians();
    let d_lon = (c2.longitud - c1.longitud).to_radians();
    let lat1 = c1.latitud.to_radians();
    let lat2 = c2.latitud.to_radians();
    let a = (d_lat / 2.0).sin().mul_add(
        (d_lat / 2.0).sin(),
        lat1.cos() * lat2.cos() * (d_lon / 2.0).sin().powi(2),
    );
    let c = 2.0 * a.sqrt().asin();
    radio_tierra_km * c
}

/// Registra una estación en el mapa de estaciones conocidas.
impl Handler<RegistrarEstacion> for GestorRegistro {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEstacion, _ctx: &mut Self::Context) {
        info!(
            "GestorRegistro: registrando estación {} en {:?}",
            msg.estacion_id, msg.coordenadas
        );
        self.estaciones_registradas.insert(
            msg.estacion_id,
            InfoEstacionRegistrada {
                estacion_id: msg.estacion_id,
                coordenadas: msg.coordenadas,
                addr_tcp: msg.addr_tcp,
            },
        );
    }
}

/// Actualiza el caché de estado de slots de una estación.
impl Handler<ActualizarEstado> for GestorRegistro {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstado, _ctx: &mut Self::Context) {
        info!(
            "GestorRegistro: actualizando caché estación {}: {} libres, {} ocupados",
            msg.estacion_id, msg.slots_libres, msg.slots_ocupados
        );
        self.cache_estado_estaciones.insert(
            msg.estacion_id,
            EstadoSlotsEstacion {
                slots_libres: msg.slots_libres,
                slots_ocupados: msg.slots_ocupados,
                timestamp: msg.timestamp,
            },
        );
    }
}

/// Devuelve un snapshot completo del registro para que el líder lo replique.
impl Handler<ObtenerRegistro> for GestorRegistro {
    type Result = MessageResult<ObtenerRegistro>;

    fn handle(&mut self, _msg: ObtenerRegistro, _ctx: &mut Self::Context) -> Self::Result {
        MessageResult(SincronizarRegistro {
            estaciones_registradas: self.estaciones_registradas.clone(),
            cache_estado_estaciones: self.cache_estado_estaciones.clone(),
        })
    }
}

/// Reemplaza el registro por el snapshot recibido del líder.
/// Se usa cuando este nodo es réplica (o acaba de pasar a líder).
impl Handler<SincronizarRegistro> for GestorRegistro {
    type Result = ();

    fn handle(&mut self, msg: SincronizarRegistro, _ctx: &mut Self::Context) {
        info!(
            "GestorRegistro: SyncRegistro recibido ({} estaciones, {} en caché)",
            msg.estaciones_registradas.len(),
            msg.cache_estado_estaciones.len()
        );
        self.estaciones_registradas = msg.estaciones_registradas;
        self.cache_estado_estaciones = msg.cache_estado_estaciones;
    }
}

/// Responde con las estaciones cercanas a las coordenadas dadas.
impl Handler<ConsultarDisponibilidadCercana> for GestorRegistro {
    type Result = MessageResult<ConsultarDisponibilidadCercana>;

    fn handle(
        &mut self,
        msg: ConsultarDisponibilidadCercana,
        _ctx: &mut Self::Context,
    ) -> Self::Result {
        let estaciones = self.buscar_estaciones_cercanas(&msg.coordenadas, msg.radio_km);
        MessageResult(RespuestaDisponibilidadCercana { estaciones })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;
    use common::{messages::ConsultarDisponibilidadCercana, types::Coordenadas};

    #[actix_rt::test]
    async fn test_registrar_y_filtrar_por_distancia() {
        let registro = GestorRegistro::new(5.0).start();

        registro
            .send(RegistrarEstacion {
                estacion_id: 1,
                coordenadas: Coordenadas {
                    latitud: -34.6176,
                    longitud: -58.3680,
                },
                addr_tcp: "127.0.0.1:8001".to_string(),
            })
            .await
            .unwrap();

        registro
            .send(RegistrarEstacion {
                estacion_id: 2,
                coordenadas: Coordenadas {
                    latitud: -34.5885,
                    longitud: -58.3974,
                },
                addr_tcp: "127.0.0.1:8002".to_string(),
            })
            .await
            .unwrap();

        registro
            .send(ActualizarEstado {
                estacion_id: 1,
                slots_libres: 10,
                slots_ocupados: 2,
                timestamp: 1_680_000_000,
            })
            .await
            .unwrap();

        let res_corta = registro
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 100,
                coordenadas: Coordenadas {
                    latitud: -34.6176,
                    longitud: -58.3680,
                },
                radio_km: 1.5,
            })
            .await
            .unwrap();

        assert_eq!(
            res_corta.estaciones.len(),
            1,
            "Debería encontrar 1 sola estación cercana"
        );
        assert_eq!(res_corta.estaciones[0].estacion_id, 1);
        assert_eq!(
            res_corta.estaciones[0].slots_libres, 10,
            "Debería traer el caché actualizado"
        );

        let res_larga = registro
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 100,
                coordenadas: Coordenadas {
                    latitud: -34.6176,
                    longitud: -58.3680,
                },
                radio_km: 10.0,
            })
            .await
            .unwrap();

        assert_eq!(
            res_larga.estaciones.len(),
            2,
            "Debería encontrar ambas estaciones"
        );
    }
}

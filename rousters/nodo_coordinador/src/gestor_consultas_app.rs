use actix::{Actor, Addr, Context, Handler, ResponseFuture};
use common::messages::{ConsultarDisponibilidadCercana, RespuestaDisponibilidadCercana};

use crate::gestor_registro::GestorRegistro;

/// Sub-actor del `NodoCoordinador` que atiende consultas de disponibilidad
/// de las aplicaciones de usuario.
///
/// Delega la búsqueda al `GestorRegistro` de forma asincrónica.
pub struct GestorConsultasApp {
    pub(crate) addr_gestor_registro: Addr<GestorRegistro>,
}

impl GestorConsultasApp {
    /// Crea un nuevo `GestorConsultasApp`.
    ///
    /// # Arguments
    /// - `addr_gestor_registro`: dirección del `GestorRegistro` para delegar búsquedas.
    pub const fn new(addr_gestor_registro: Addr<GestorRegistro>) -> Self {
        Self {
            addr_gestor_registro,
        }
    }
}

impl Actor for GestorConsultasApp {
    type Context = Context<Self>;
}

/// Responde a una consulta de disponibilidad delegando en `GestorRegistro`.
impl Handler<ConsultarDisponibilidadCercana> for GestorConsultasApp {
    type Result = ResponseFuture<RespuestaDisponibilidadCercana>;

    fn handle(
        &mut self,
        msg: ConsultarDisponibilidadCercana,
        _ctx: &mut Self::Context,
    ) -> Self::Result {
        let addr_registro = self.addr_gestor_registro.clone();

        Box::pin(async move {
            (addr_registro.send(msg).await).unwrap_or_else(|_| RespuestaDisponibilidadCercana {
                estaciones: Vec::new(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gestor_registro::{GestorRegistro, RegistrarEstacion};
    use actix::Actor;
    use common::{messages::ConsultarDisponibilidadCercana, types::Coordenadas};

    /// Verifica que `GestorConsultasApp` delega correctamente en `GestorRegistro`
    /// y devuelve las estaciones cercanas registradas.
    #[actix_rt::test]
    async fn test_delegacion_asincronica_consultas() {
        let registro = GestorRegistro::new(5.0).start();

        registro
            .send(RegistrarEstacion {
                estacion_id: 99,
                coordenadas: Coordenadas {
                    latitud: -34.6037,
                    longitud: -58.3816,
                },
                addr_tcp: "127.0.0.1:9090".to_string(),
            })
            .await
            .unwrap();

        let consultas_app = GestorConsultasApp::new(registro.clone()).start();

        let respuesta = consultas_app
            .send(ConsultarDisponibilidadCercana {
                usuario_id: 42,
                coordenadas: Coordenadas {
                    latitud: -34.6037,
                    longitud: -58.3816,
                },
                radio_km: 2.0,
            })
            .await
            .unwrap();

        assert_eq!(respuesta.estaciones.len(), 1);
        assert_eq!(respuesta.estaciones[0].estacion_id, 99);
        assert_eq!(respuesta.estaciones[0].addr_tcp, "127.0.0.1:9090");
    }
}

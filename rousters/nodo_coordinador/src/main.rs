mod nodo_coordinador;
mod gestor_log;
mod gestor_registro;
mod gestor_consultas_app;
mod gestor_lider;
mod persistencia;
mod error;

use actix::Actor;
use crate::error::NodoCoordinadorError;
use crate::nodo_coordinador::NodoCoordinador;
use common::parse_arg;
use log::{error, info};
use std::env;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    let args: Vec<String> = env::args().collect();

    let nodo_id: u32 = parse_arg(&args[1], "nodo_id");
    let bind_addr = &args[2];
    let vecinos_str = &args[3];

    info!("NodoCoordinador {} iniciando en {}", nodo_id, bind_addr);

    let mut vecinos: Vec<(u32, String)> = Vec::new();
    for parte in vecinos_str.split(',') {
        if parte.is_empty() {
            continue;
        }
        let mut partes = parte.split(':');
        let id_str = match partes.next() {
            Some(v) => v,
            None => {
                error!(
                    "{}",
                    NodoCoordinadorError::ParseError(format!(
                        "formato de vecino inválido, se esperaba 'id:addr', se obtuvo '{}'",
                        parte
                    ))
                );
                std::process::exit(1);
            }
        };
        let id: u32 = parse_arg(id_str, "vecino_id");
        let addr = match partes.next() {
            Some(v) => v.to_string(),
            None => {
                error!(
                    "{}",
                    NodoCoordinadorError::ParseError(format!(
                        "vecino '{}' no tiene dirección",
                        parte
                    ))
                );
                std::process::exit(1);
            }
        };
        vecinos.push((id, addr));
    }

    let nodo = NodoCoordinador::new(nodo_id, bind_addr.to_string(), vecinos);
    let _addr = nodo.start();

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {}", e);
        std::process::exit(1);
    }
    info!("NodoCoordinador {} finalizando", nodo_id);
}

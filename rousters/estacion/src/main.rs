//! Punto de entrada del proceso `Estacion`.
//!
//! Recibe por argumentos: `estacion_id`, `cant_slots`, `bind_addr`,
//! lista de direcciones TCP del clúster coordinador y dirección TCP
//! del `ProcesadorPagos`. Inicializa el actor `EstacionActor` y
//! espera la señal de terminación.

mod estacion;
mod slot_actor;
mod administrador_red;
mod persistencia;
mod error;

use actix::Actor;
use crate::estacion::EstacionActor;
use common::{parse_arg, Coordenadas};
use log::info;
use std::env;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    let args: Vec<String> = env::args().collect();

    let estacion_id: u32 = parse_arg(&args[1], "estacion_id");
    let cant_slots: u32 = parse_arg(&args[2], "cant_slots");
    let bind_addr = &args[3];
    let latitud: f64 = parse_arg(&args[4], "latitud");
    let longitud: f64 = parse_arg(&args[5], "longitud");
    let coordinadores_str = &args[6];
    let addr_banco = &args[7];

    info!(
        "Estacion {} iniciando en {} con {} slots",
        estacion_id, bind_addr, cant_slots
    );

    let mut coordinadores: Vec<String> = Vec::new();
    for addr in coordinadores_str.split(',') {
        if !addr.is_empty() {
            coordinadores.push(addr.to_string());
        }
    }

    let estacion = EstacionActor::new(
        estacion_id,
        cant_slots,
        bind_addr.to_string(),
        Coordenadas { latitud, longitud },
        coordinadores,
        addr_banco.to_string(),
    );
    let _addr = estacion.start();

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {}", e);
        std::process::exit(1);
    }
    info!("Estacion {} finalizando", estacion_id);
}

//! Punto de entrada del proceso `ProcesadorPagos`.
//!
//! Recibe por argumento la dirección TCP de escucha. Inicializa el actor
//! `ProcesadorPagos` y espera la señal de terminación.

mod procesador_pagos;
mod error;

use actix::Actor;
use crate::procesador_pagos::ProcesadorPagos;
use log::info;
use std::env;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    let args: Vec<String> = env::args().collect();

    let bind_addr = &args[1];

    info!("ProcesadorPagos iniciando en {}", bind_addr);

    let pagos = ProcesadorPagos::new(bind_addr.to_string());
    let _addr = pagos.start();

    tokio::signal::ctrl_c().await.unwrap();
}

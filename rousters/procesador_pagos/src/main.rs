//! Punto de entrada del proceso `ProcesadorPagos`.
//!
//! Recibe por argumento la dirección TCP de escucha. Inicializa el actor
//! `ProcesadorPagos` y espera la señal de terminación.

mod error;
mod procesador_pagos;

use crate::procesador_pagos::ProcesadorPagos;
use actix::Actor;
use log::info;
use std::env;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    const ARG_BIND_ADDR: usize = 1;

    let args: Vec<String> = env::args().collect();

    let bind_addr = &args[ARG_BIND_ADDR];

    info!("ProcesadorPagos iniciando en {}", bind_addr);

    let pagos = ProcesadorPagos::new(bind_addr.to_string());
    let _addr = pagos.start();

    let _ = tokio::signal::ctrl_c().await;
}

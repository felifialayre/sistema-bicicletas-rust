//! Punto de entrada del proceso `AppUsuario`.
//!
//! Recibe por argumentos: `usuario_id` y lista de direcciones TCP del
//! clúster coordinador. Inicializa el actor `AppUsuario` y espera
//! la señal de terminación.

mod app_usuario;
mod error;

use crate::app_usuario::AppUsuario;
use actix::Actor;
use common::parse_arg;
use log::info;
use std::env;

const ARG_USUARIO_ID: usize = 1;
const ARG_COORDINADORES: usize = 2;

#[actix_rt::main]
async fn main() {
    env_logger::builder().format_target(false).init();

    let args: Vec<String> = env::args().collect();

    let usuario_id: u32 = parse_arg(&args[ARG_USUARIO_ID], "usuario_id");
    let coordinadores_str = &args[ARG_COORDINADORES];

    let mut coordinadores: Vec<String> = Vec::new();
    for addr in coordinadores_str.split(',') {
        if !addr.is_empty() {
            coordinadores.push(addr.to_string());
        }
    }

    info!(
        "AppUsuario {} iniciando con {} coordinadores",
        usuario_id,
        coordinadores.len()
    );

    let app = AppUsuario::new(usuario_id, coordinadores);
    let _addr = app.start();

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {e}");
        std::process::exit(1);
    }
}

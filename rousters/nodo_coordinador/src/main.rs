//! Punto de entrada del proceso `NodoCoordinador`.
//!
//! Recibe por argumentos: `nodo_id`, `bind_addr` y lista de vecinos
//! en formato `id:addr,id:addr,...`. Inicializa los cuatro sub-actores
//! (`GestorLog`, `GestorRegistro`, `GestorConsultasApp`, `GestorLider`),
//! los inyecta en el `NodoCoordinador` y lo inicia.

mod error;
mod gestor_consultas_app;
mod gestor_lider;
mod gestor_log;
mod gestor_registro;
mod merge_logs;
mod nodo_coordinador;
mod persistencia;

use actix::Actor;
use common::parse_arg;
use log::info;

use crate::gestor_consultas_app::GestorConsultasApp;
use crate::gestor_lider::GestorLider;
use crate::gestor_log::GestorLog;
use crate::gestor_registro::GestorRegistro;
use crate::nodo_coordinador::NodoCoordinador;
use crate::persistencia::Persistencia;

#[actix_rt::main]
async fn main() {
    const ARG_NODO_ID: usize = 1;
    const ARG_BIND_ADDR: usize = 2;
    const ARG_VECINOS: usize = 3;

    env_logger::builder().format_target(false).init();
    let args: Vec<String> = std::env::args().collect();

    let nodo_id: u32 = parse_arg(&args[ARG_NODO_ID], "nodo_id");
    let bind_addr = &args[ARG_BIND_ADDR];
    let vecinos_str = &args[ARG_VECINOS];

    info!("NodoCoordinador {nodo_id} iniciando en {bind_addr}");

    let mut vecinos: Vec<(u32, String)> = Vec::new();
    for parte in vecinos_str.split(',') {
        if parte.is_empty() {
            continue;
        }
        let Some((id_str, addr)) = parte.split_once(':') else {
            log::warn!("vecino mal formado, se ignora: {parte}");
            continue;
        };
        let id: u32 = parse_arg(id_str, "vecino_id");
        vecinos.push((id, addr.to_string()));
    }

    let persistencia = Persistencia::new(nodo_id).expect("Error creando persistencia");
    let gestor_log = GestorLog::new(persistencia).start();
    let gestor_registro = GestorRegistro::new(5.0).start();
    let gestor_consultas_app = GestorConsultasApp::new(gestor_registro.clone()).start();
    let gestor_lider = GestorLider::new(nodo_id).start();

    let mut nodo = NodoCoordinador::new(nodo_id, bind_addr.clone(), vecinos);
    nodo.set_sub_actores(
        gestor_log,
        gestor_registro,
        gestor_consultas_app,
        gestor_lider,
    );
    let _addr = nodo.start();

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {e}");
        std::process::exit(1);
    }
    info!("NodoCoordinador {nodo_id} finalizando");
}

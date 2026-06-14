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
mod nodo_coordinador;
mod persistencia;
mod merge_logs;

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
    env_logger::init();
    let args: Vec<String> = std::env::args().collect();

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
        let id_str = partes.next().unwrap_or("");
        let id: u32 = parse_arg(id_str, "vecino_id");
        let addr = partes
            .next()
            .unwrap_or("")
            .to_string();
        vecinos.push((id, addr));
    }

    let persistencia = Persistencia::new(nodo_id).expect("Error creando persistencia");
    let gestor_log = GestorLog::new(persistencia).start();
    let gestor_registro = GestorRegistro::new(5.0).start();
    let gestor_consultas_app = GestorConsultasApp::new(gestor_registro.clone()).start();
    let gestor_lider = GestorLider::new(nodo_id).start();

    let mut nodo = NodoCoordinador::new(nodo_id, bind_addr.to_string(), vecinos);
    nodo.set_sub_actores(gestor_log, gestor_registro, gestor_consultas_app, gestor_lider);
    let _addr = nodo.start();

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {}", e);
        std::process::exit(1);
    }
    info!("NodoCoordinador {} finalizando", nodo_id);
}

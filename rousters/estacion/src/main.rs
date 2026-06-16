mod administrador_red;
mod error;
mod estacion;
mod persistencia;
mod slot_actor;

use crate::administrador_red::{MostrarEstadoRed, ToggleConexion};
use crate::estacion::{EstacionActor, MostrarEstado};
use actix::Actor;
use common::{parse_arg, types::Coordenadas};
use log::info;
use std::env;

async fn leer_linea() -> Option<String> {
    tokio::task::spawn_blocking(|| {
        let mut s = String::new();
        print!("Opcion: ");
        std::io::Write::flush(&mut std::io::stdout()).ok();
        match std::io::stdin().read_line(&mut s) {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(s),
        }
    })
    .await
    .ok()
    .flatten()
}

#[actix_rt::main]
async fn main() {
    const MIN_SLOTS: u32 = 10;
    const MAX_SLOTS: u32 = 20;
    const ARG_ESTACION_ID: usize = 1;
    const ARG_CANT_SLOTS: usize = 2;
    const ARG_BIND_ADDR: usize = 3;
    const ARG_LATITUD: usize = 4;
    const ARG_LONGITUD: usize = 5;
    const ARG_COORDINADORES: usize = 6;
    const ARG_BANCO: usize = 7;

    env_logger::init();
    let args: Vec<String> = env::args().collect();

    let estacion_id: u32 = parse_arg(&args[ARG_ESTACION_ID], "estacion_id");
    let cant_slots: u32 = parse_arg(&args[ARG_CANT_SLOTS], "cant_slots");

    if !(MIN_SLOTS..=MAX_SLOTS).contains(&cant_slots) {
        eprintln!(
            "Error: cantidad de slots debe estar entre 10 y 20 (recibido: {})",
            cant_slots
        );
        std::process::exit(1);
    }

    let bind_addr = &args[ARG_BIND_ADDR];
    let latitud: f64 = parse_arg(&args[ARG_LATITUD], "latitud");
    let longitud: f64 = parse_arg(&args[ARG_LONGITUD], "longitud");
    let coordinadores_str = &args[ARG_COORDINADORES];
    let addr_banco = &args[ARG_BANCO];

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
    let addr = estacion.start();

    // Interactive menu en background (no bloquea el runtime)
    let addr_menu = addr.clone();
    actix::spawn(async move {
        println!();
        println!("=== ESTACION {} - MENU INTERACTIVO ===", estacion_id);
        println!("(Los logs de operaciones se muestran arriba)");
        loop {
            println!();
            println!("--- Menu Estacion {} ---", estacion_id);
            println!("1. Mostrar estado");
            println!("2. Mostrar estado de red");
            println!("3. Simular desconexion de red");
            println!("4. Reconectar");
            println!("5. Salir");

            let input = match leer_linea().await {
                Some(s) => s,
                None => break,
            };

            match input.trim() {
                "1" => {
                    addr_menu.do_send(MostrarEstado);
                    addr_menu.do_send(MostrarEstadoRed);
                }
                "2" => {
                    addr_menu.do_send(MostrarEstadoRed);
                }
                "3" => {
                    addr_menu.do_send(ToggleConexion { conectado: false });
                    println!(
                        "[SIMULACION] Desconexion activada. La estacion no se comunica con nodos."
                    );
                }
                "4" => {
                    addr_menu.do_send(ToggleConexion { conectado: true });
                    println!("[SIMULACION] Reconectando...");
                }
                "5" => {
                    println!("Saliendo...");
                    break;
                }
                "" => {}
                _ => println!("Opcion invalida. Ingrese 1-5."),
            }
        }
    });

    // Main future: esperar ctrl+c
    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("Error configurando signal handler: {}", e);
        std::process::exit(1);
    }
    info!("Estacion {} finalizando", estacion_id);
}

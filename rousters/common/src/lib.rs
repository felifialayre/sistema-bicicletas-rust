//! Tipos, mensajes y utilidades compartidas entre todos los módulos del sistema.
//!
//! Este crate define las estructuras de datos comunes (`types`), los mensajes
//! que intercambian los actores (`messages`), y utilidades como `timestamp_secs` y `parse_arg`.

pub mod error;
pub mod messages;
pub mod types;

pub use error::timestamp_secs;
pub use messages::*;
pub use types::*;

/// Parsea un argumento de línea de comandos a un tipo genérico.
///
/// # Arguments
/// - `arg`: valor crudo del argumento en string.
/// - `name`: nombre descriptivo del argumento (usado en el mensaje de error).
///
/// # Returns
/// - `T`: valor parseado.
///
/// # Panics
/// Finaliza el proceso con código `1` si el argumento no puede parsearse.
pub fn parse_arg<T: std::str::FromStr>(arg: &str, name: &str) -> T {
    match arg.parse::<T>() {
        Ok(v) => v,
        Err(_) => {
            eprintln!("Error: {} inválido: {}", name, arg);
            std::process::exit(1);
        }
    }
}

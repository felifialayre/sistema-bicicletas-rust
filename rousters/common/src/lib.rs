//! Tipos, mensajes y utilidades compartidas entre todos los módulos del sistema.
//!
//! Este crate define las estructuras de datos comunes (`types`), los mensajes
//! que intercambian los actores (`messages`), y utilidades como `timestamp_secs` y `parse_arg`.

pub mod error;
pub mod messages;
pub mod types;

pub use error::timestamp_secs;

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
#[must_use]
pub fn parse_arg<T: std::str::FromStr>(arg: &str, name: &str) -> T {
    arg.parse::<T>().unwrap_or_else(|_| {
        eprintln!("Error: {name} inválido: {arg}");
        std::process::exit(1)
    })
}

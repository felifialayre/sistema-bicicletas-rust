pub mod error;
pub mod messages;
pub mod types;

pub use error::timestamp_secs;
pub use messages::*;
pub use types::*;

/// Parsea un argumento de línea de comandos a un tipo genérico.
pub fn parse_arg<T: std::str::FromStr>(arg: &str, name: &str) -> T {
    arg.parse::<T>()
        .unwrap_or_else(|_| {
            eprintln!("Error: {} inválido: {}", name, arg);
            std::process::exit(1);
        })
}

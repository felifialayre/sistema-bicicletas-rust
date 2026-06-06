use std::fmt;

#[derive(Debug)]
pub enum ProcesadorPagosError {
    SystemTime(String),
}

impl fmt::Display for ProcesadorPagosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProcesadorPagosError::SystemTime(msg) => {
                write!(f, "Error de reloj del sistema: {}", msg)
            }
        }
    }
}

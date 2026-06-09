use std::fmt;

#[derive(Debug)]
#[allow(dead_code)]
pub enum EstacionError {
    SystemTime(String),
}

impl fmt::Display for EstacionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EstacionError::SystemTime(msg) => {
                write!(f, "Error de reloj del sistema: {}", msg)
            }
        }
    }
}

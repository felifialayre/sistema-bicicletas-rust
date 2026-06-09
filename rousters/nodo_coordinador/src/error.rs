use std::fmt;

#[derive(Debug)]
#[allow(dead_code)]
pub enum NodoCoordinadorError {
    ParseError(String),
}

impl fmt::Display for NodoCoordinadorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodoCoordinadorError::ParseError(msg) => {
                write!(f, "Error de parseo: {}", msg)
            }
        }
    }
}

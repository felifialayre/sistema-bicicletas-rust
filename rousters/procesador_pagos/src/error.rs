use std::fmt;

/// Errores específicos del módulo `ProcesadorPagos`.
#[derive(Debug)]
pub enum ProcesadorPagosError {
    /// Error al obtener el timestamp del sistema.
    SystemTime(String),
}

impl fmt::Display for ProcesadorPagosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SystemTime(msg) => {
                write!(f, "Error de reloj del sistema: {msg}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_system_time_display() {
        let err = ProcesadorPagosError::SystemTime("reloj roto".into());
        assert_eq!(
            err.to_string(),
            "Error de reloj del sistema: reloj roto"
        );
    }

    #[test]
    fn test_system_time_debug() {
        let err = ProcesadorPagosError::SystemTime("test".into());
        assert_eq!(format!("{:?}", err), "SystemTime(\"test\")");
    }
}

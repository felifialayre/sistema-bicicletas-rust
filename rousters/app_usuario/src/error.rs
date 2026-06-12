use std::fmt;

/// Errores específicos del módulo `AppUsuario`.
#[derive(Debug)]
#[allow(dead_code)]
pub enum AppUsuarioError {
    /// Error al obtener el timestamp del sistema.
    SystemTime(String),
    /// Un campo esperado en un mensaje no estaba presente.
    CampoAusente(String),
}

impl fmt::Display for AppUsuarioError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AppUsuarioError::SystemTime(msg) => {
                write!(f, "Error de reloj del sistema: {}", msg)
            }
            AppUsuarioError::CampoAusente(msg) => {
                write!(f, "Campo esperado ausente: {}", msg)
            }
        }
    }
}

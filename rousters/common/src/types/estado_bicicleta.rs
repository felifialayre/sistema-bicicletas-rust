use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoBicicleta {
    Disponible,
    Alquilada,
    PosibleRobo,
}

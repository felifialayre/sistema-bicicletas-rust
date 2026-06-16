use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfoNodo {
    pub id: u32,
    pub addr_tcp: String,
}

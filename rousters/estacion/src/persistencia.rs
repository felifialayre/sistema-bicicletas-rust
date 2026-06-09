use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

/// Persiste operaciones pendientes a disco en formato JSONL.
/// Se usa para Store and Forward cuando no hay conexión con el coordinador.
#[allow(dead_code)]
pub struct AlmacenLocal {
    estacion_id: u32,
    ruta: PathBuf,
    pendientes: HashSet<String>,
}

#[allow(dead_code)]
impl AlmacenLocal {
    pub fn new(estacion_id: u32) -> std::io::Result<Self> {
        let ruta = PathBuf::from(format!("log_estacion_{}.jsonl", estacion_id));
        let mut pendientes = HashSet::new();

        if ruta.exists() {
            let archivo = fs::File::open(&ruta)?;
            for linea in BufReader::new(archivo).lines().map_while(Result::ok) {
                pendientes.insert(linea);
            }
        }

        Ok(Self {
            estacion_id,
            ruta,
            pendientes,
        })
    }

    pub fn agregar_pendiente(&mut self, linea: &str) -> std::io::Result<()> {
        let mut archivo = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.ruta)?;
        writeln!(archivo, "{}", linea)?;
        self.pendientes.insert(linea.to_string());
        Ok(())
    }
}

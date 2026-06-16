use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

/// Almacenamiento local persistente en formato JSONL para la estación.
///
/// Se usa para **Store and Forward**: cuando la estación no tiene conexión
/// con el coordinador, persiste las operaciones pendientes a disco y las
/// reenvía al reconectarse. El archivo generado es `log_estacion_{id}.jsonl`.
///
/// Mantiene un conjunto en memoria de las líneas ya escritas para evitar
/// duplicados dentro de una misma sesión.
pub struct AlmacenLocal {
    ruta: PathBuf,
    pendientes: HashSet<String>,
}

impl AlmacenLocal {
    /// Crea o abre el archivo de log local para la estación.
    ///
    /// Si el archivo ya existe, carga las líneas previas en memoria
    /// para mantener la idempotencia.
    ///
    /// # Arguments
    /// - `estacion_id`: identificador de la estación (define el nombre del archivo).
    ///
    /// # Returns
    /// - `Ok(AlmacenLocal)` si se pudo abrir/crear el archivo.
    /// - `Err(std::io::Error)` si falla la operación de archivo.
    pub fn new(estacion_id: u32) -> std::io::Result<Self> {
        let ruta = PathBuf::from(format!("log_estacion_{estacion_id}.jsonl"));
        let mut pendientes = HashSet::new();

        if ruta.exists() {
            let archivo = fs::File::open(&ruta)?;
            for linea in BufReader::new(archivo).lines().map_while(Result::ok) {
                pendientes.insert(linea);
            }
        }

        Ok(Self { ruta, pendientes })
    }

    /// Agrega una línea al archivo de log local.
    ///
    /// # Arguments
    /// - `linea`: contenido JSONL a persistir.
    ///
    /// # Returns
    /// - `Ok(())` si se pudo escribir.
    /// - `Err(std::io::Error)` si falla la escritura.
    pub fn agregar_pendiente(&mut self, linea: &str) -> std::io::Result<()> {
        let mut archivo = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.ruta)?;
        writeln!(archivo, "{linea}")?;
        self.pendientes.insert(linea.to_string());
        Ok(())
    }

    /// Devuelve una copia de todas las líneas pendientes almacenadas en memoria.
    pub fn obtener_pendientes(&self) -> Vec<String> {
        self.pendientes.iter().cloned().collect()
    }

    /// Elimina una línea del conjunto de pendientes y reescribe el archivo en disco.
    ///
    /// # Arguments
    /// - `linea`: contenido JSONL a remover.
    ///
    /// # Returns
    /// - `Ok(())` si se pudo reescribir el archivo.
    /// - `Err(std::io::Error)` si falla la escritura.
    pub fn remover_pendiente(&mut self, linea: &str) -> std::io::Result<()> {
        self.pendientes.remove(linea);
        let mut archivo = fs::File::create(&self.ruta)?;
        for l in &self.pendientes {
            writeln!(archivo, "{l}")?;
        }
        Ok(())
    }
}

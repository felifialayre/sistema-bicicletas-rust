use common::types::EntradaLog;
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

/// Persiste el log del coordinador a disco en formato JSONL y
/// lleva un conjunto en memoria de `operacion_id` procesados para idempotencia.
///
/// El archivo generado es `log_coordinador_{nodo_id}.jsonl`. Cada línea
/// es una `EntradaLog` serializada como JSON.
#[allow(dead_code)]
pub struct Persistencia {
    nodo_id: u32,
    ruta_log: PathBuf,
    procesados: HashSet<String>,
}

impl Persistencia {
    /// Crea o abre el archivo de log para un nodo coordinador.
    ///
    /// Si el archivo ya existe, carga los `operacion_id` existentes en
    /// memoria para mantener la idempotencia.
    ///
    /// # Arguments
    /// - `nodo_id`: identificador del nodo (define el nombre del archivo).
    ///
    /// # Returns
    /// - `Ok(Persistencia)` si se pudo abrir/crear el archivo.
    /// - `Err(std::io::Error)` si falla la operación de archivo.
    pub fn new(nodo_id: u32) -> std::io::Result<Self> {
        let ruta_log = PathBuf::from(format!("log_coordinador_{}.jsonl", nodo_id));
        let mut procesados = HashSet::new();

        if ruta_log.exists() {
            let archivo = fs::File::open(&ruta_log)?;
            for linea in BufReader::new(archivo).lines().map_while(Result::ok) {
                if let Ok(entrada) = serde_json::from_str::<EntradaLog>(&linea) {
                    procesados.insert(entrada.operacion_id);
                }
            }
        }

        Ok(Self {
            nodo_id,
            ruta_log,
            procesados,
        })
    }

    /// Verifica si un `operacion_id` ya fue procesado (idempotencia).
    pub fn esta_procesado(&self, operacion_id: &str) -> bool {
        self.procesados.contains(operacion_id)
    }

    /// Registra una entrada en el archivo de log si no fue procesada antes.
    ///
    /// # Arguments
    /// - `entrada`: entrada del log a persistir.
    ///
    /// # Returns
    /// - `Ok(())` si se pudo escribir o ya existía.
    /// - `Err(std::io::Error)` si falla la escritura o serialización.
    pub fn registrar_entrada(&mut self, entrada: &EntradaLog) -> std::io::Result<()> {
        if self.procesados.contains(&entrada.operacion_id) {
            return Ok(());
        }
        let linea = serde_json::to_string(entrada)?;
        let mut archivo = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.ruta_log)?;
        writeln!(archivo, "{}", linea)?;
        self.procesados.insert(entrada.operacion_id.clone());
        Ok(())
    }

    /// Lee todas las entradas del archivo de log.
    ///
    /// # Returns
    /// - `Vec<EntradaLog>`: entradas deserializadas del archivo.
    pub fn leer_todas(&self) -> Vec<EntradaLog> {
        let mut entradas = Vec::new();
        if let Ok(archivo) = fs::File::open(&self.ruta_log) {
            for linea in BufReader::new(archivo).lines().map_while(Result::ok) {
                if let Ok(entrada) = serde_json::from_str(&linea) {
                    entradas.push(entrada);
                }
            }
        }
        entradas
    }
}

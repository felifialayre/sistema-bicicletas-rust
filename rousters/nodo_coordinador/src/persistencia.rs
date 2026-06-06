use common::EntradaLog;
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

/// Persiste el log del coordinador a disco en formato JSONL y
/// lleva un conjunto en memoria de `operacion_id` procesados para idempotencia.
pub struct Persistencia {
    nodo_id: u32,
    ruta_log: PathBuf,
    procesados: HashSet<String>,
}

impl Persistencia {
    pub fn new(nodo_id: u32) -> std::io::Result<Self> {
        let ruta_log = PathBuf::from(format!("log_coordinador_{}.jsonl", nodo_id));
        let mut procesados = HashSet::new();

        if ruta_log.exists() {
            let archivo = fs::File::open(&ruta_log)?;
            for linea in BufReader::new(archivo).lines() {
                if let Ok(linea) = linea {
                    if let Ok(entrada) = serde_json::from_str::<EntradaLog>(&linea) {
                        procesados.insert(entrada.operacion_id);
                    }
                }
            }
        }

        Ok(Self {
            nodo_id,
            ruta_log,
            procesados,
        })
    }

    pub fn esta_procesado(&self, operacion_id: &str) -> bool {
        self.procesados.contains(operacion_id)
    }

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

    pub fn leer_todas(&self) -> Vec<EntradaLog> {
        let mut entradas = Vec::new();
        if let Ok(archivo) = fs::File::open(&self.ruta_log) {
            for linea in BufReader::new(archivo).lines() {
                if let Ok(linea) = linea {
                    if let Ok(entrada) = serde_json::from_str(&linea) {
                        entradas.push(entrada);
                    }
                }
            }
        }
        entradas
    }
}

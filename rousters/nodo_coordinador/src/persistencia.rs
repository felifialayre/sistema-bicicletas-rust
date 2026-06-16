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
        let ruta_log = PathBuf::from(format!("log_coordinador_{nodo_id}.jsonl"));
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
        writeln!(archivo, "{linea}")?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::TipoEvento;

    fn id_test() -> u32 {
        use std::sync::atomic::{AtomicU32, Ordering};
        static COUNTER: AtomicU32 = AtomicU32::new(100);
        COUNTER.fetch_add(1, Ordering::SeqCst)
    }

    fn entrada_ejemplo(op_id: &str) -> EntradaLog {
        EntradaLog {
            operacion_id: op_id.to_string(),
            tipo: TipoEvento::Alquiler,
            bici_id: 1,
            usuario_id: 1,
            estacion_id: 1,
            timestamp: 100,
            monto: None,
        }
    }

    #[test]
    fn test_new_ok() {
        let id = id_test();
        let p = Persistencia::new(id).unwrap();
        assert_eq!(p.nodo_id, id);
        let _ = std::fs::remove_file(&p.ruta_log);
    }

    #[test]
    fn test_esta_procesado_devuelve_false_inicialmente() {
        let id = id_test();
        let p = Persistencia::new(id).unwrap();
        assert!(!p.esta_procesado("cualquiera"));
        let _ = std::fs::remove_file(&p.ruta_log);
    }

    #[test]
    fn test_registrar_entrada_nueva() {
        let id = id_test();
        let mut p = Persistencia::new(id).unwrap();
        let e = entrada_ejemplo("op-nueva");
        p.registrar_entrada(&e).unwrap();
        assert!(p.esta_procesado("op-nueva"));
        let _ = std::fs::remove_file(&p.ruta_log);
    }

    #[test]
    fn test_registrar_entrada_duplicada_idempotente() {
        let id = id_test();
        let mut p = Persistencia::new(id).unwrap();
        let e = entrada_ejemplo("dup");
        p.registrar_entrada(&e).unwrap();
        p.registrar_entrada(&e).unwrap();
        let todas = p.leer_todas();
        assert_eq!(todas.len(), 1);
        let _ = std::fs::remove_file(&p.ruta_log);
    }

    #[test]
    fn test_leer_todas_devuelve_entradas_escritas() {
        let id = id_test();
        let mut p = Persistencia::new(id).unwrap();
        p.registrar_entrada(&entrada_ejemplo("a")).unwrap();
        p.registrar_entrada(&entrada_ejemplo("b")).unwrap();
        let todas = p.leer_todas();
        assert_eq!(todas.len(), 2);
        assert!(todas.iter().any(|e| e.operacion_id == "a"));
        assert!(todas.iter().any(|e| e.operacion_id == "b"));
        let _ = std::fs::remove_file(&p.ruta_log);
    }

    #[test]
    fn test_new_carga_procesados_de_archivo_existente() {
        let id = id_test();
        let ruta = format!("log_coordinador_{id}.jsonl");
        let e = entrada_ejemplo("existente");
        let linea = serde_json::to_string(&e).unwrap();
        std::fs::write(&ruta, linea).unwrap();
        let p = Persistencia::new(id).unwrap();
        assert!(p.esta_procesado("existente"));
        let _ = std::fs::remove_file(&p.ruta_log);
    }
}

use common::types::EntradaLog;
use std::collections::HashMap;

/// Combina múltiples logs (propio + vecinos) en uno solo, descartando entradas
/// duplicadas por `operacion_id` y ordenando por `timestamp`.
pub fn merge_logs(logs: Vec<Vec<EntradaLog>>) -> Vec<EntradaLog> {
    let mut por_operacion: HashMap<String, EntradaLog> = HashMap::new();

    for log in logs {
        for entrada in log {
            por_operacion
                .entry(entrada.operacion_id.clone())
                .or_insert(entrada);
        }
    }

    let mut resultado: Vec<EntradaLog> = por_operacion.into_values().collect();
    resultado.sort_by_key(|e| e.timestamp);

    resultado
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::TipoEvento;

    /// Crea una `EntradaLog` de prueba con los campos dados.
    fn entrada(operacion_id: &str, bici_id: u32, timestamp: u64, tipo: TipoEvento) -> EntradaLog {
        EntradaLog {
            operacion_id: operacion_id.to_string(),
            tipo,
            bici_id,
            usuario_id: 1,
            estacion_id: 1,
            timestamp,
            monto: None,
        }
    }

    #[test]
    fn merge_de_logs_vacios() {
        let resultado = merge_logs(vec![vec![], vec![], vec![]]);
        assert!(resultado.is_empty());
    }

    #[test]
    fn merge_de_un_solo_nodo() {
        let log = vec![
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
            entrada("op-2", 2, 2000, TipoEvento::Alquiler),
        ];
        let resultado = merge_logs(vec![log]);
        assert_eq!(resultado.len(), 2);
        assert_eq!(resultado[0].operacion_id, "op-1");
        assert_eq!(resultado[1].operacion_id, "op-2");
    }

    #[test]
    fn duplicados_entre_nodos_se_descartan() {
        let log_nodo_1 = vec![
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
            entrada("op-2", 2, 2000, TipoEvento::Alquiler),
        ];
        let log_nodo_2 = vec![
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
            entrada("op-2", 2, 2000, TipoEvento::Alquiler),
        ];

        let resultado = merge_logs(vec![log_nodo_1, log_nodo_2]);

        assert_eq!(resultado.len(), 2, "Duplicados deben descartarse");
    }

    #[test]
    fn entradas_unicas_de_distintos_nodos_se_combinan() {
        let log_nodo_1 = vec![entrada("op-1", 1, 1000, TipoEvento::Alquiler)];
        let log_nodo_2 = vec![entrada("op-2", 2, 2000, TipoEvento::Alquiler)];
        let log_nodo_3 = vec![entrada("op-3", 3, 3000, TipoEvento::Devolucion)];

        let resultado = merge_logs(vec![log_nodo_1, log_nodo_2, log_nodo_3]);

        assert_eq!(resultado.len(), 3, "Deben combinarse las 3 entradas únicas");
    }

    #[test]
    fn resultado_ordenado_por_timestamp() {
        let log_nodo_1 = vec![
            entrada("op-3", 3, 3000, TipoEvento::Devolucion),
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
        ];
        let log_nodo_2 = vec![entrada("op-2", 1, 2000, TipoEvento::Devolucion)];

        let resultado = merge_logs(vec![log_nodo_1, log_nodo_2]);

        assert_eq!(resultado.len(), 3);
        assert_eq!(
            resultado[0].timestamp, 1000,
            "Primera entrada debe ser la más antigua"
        );
        assert_eq!(resultado[1].timestamp, 2000);
        assert_eq!(
            resultado[2].timestamp, 3000,
            "Última entrada debe ser la más reciente"
        );
    }

    #[test]
    fn caso_real_post_bully() {
        let log_nodo_1 = vec![
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
            entrada("op-2", 2, 2000, TipoEvento::Alquiler),
            entrada("op-3", 1, 3000, TipoEvento::Devolucion),
        ];
        let log_nodo_2 = vec![
            entrada("op-1", 1, 1000, TipoEvento::Alquiler),
            entrada("op-2", 2, 2000, TipoEvento::Alquiler),
        ];
        let log_nodo_3 = vec![entrada("op-1", 1, 1000, TipoEvento::Alquiler)];

        let resultado = merge_logs(vec![log_nodo_1, log_nodo_2, log_nodo_3]);

        assert_eq!(resultado.len(), 3, "Deben quedar 3 entradas únicas");
        assert!(
            resultado.iter().any(|e| e.operacion_id == "op-3"),
            "La entrada que solo tenía el líder debe estar en el merge"
        );
        assert_eq!(resultado[0].timestamp, 1000);
        assert_eq!(resultado[1].timestamp, 2000);
        assert_eq!(resultado[2].timestamp, 3000);
    }
}

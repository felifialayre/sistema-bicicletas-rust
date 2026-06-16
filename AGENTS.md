# Proyecto: Sistema de Alquiler de Bicicletas Distribuido

## Stack
- Rust + actix (actores)
- TCP para toda comunicación (network crate propia con CommunicationHandler, Acceptor, conector)
- Serialización JSON (serde)
- Sin base de datos — logs persistentes en archivos `.jsonl`

## Procesos
| Proceso | Puerto default | Propósito |
|---------|---------------|-----------|
| `procesador_pagos` | 6000 | Mock del banco (siempre aprueba) |
| `nodo_coordinador` | 9001+ | Clúster coordinador con líder por Bully |
| `estacion` | 7001+ | Estación con slots y bicis |
| `app_usuario` | — | Cliente interactivo |

## Arquitectura
- **Bully** para elección de líder (ID más alto gana)
- **Lock distribuido centralizado**: el líder arbitra un lock único sobre el log global
- **Store & Forward**: estaciones siguen operando offline, encolan operaciones y las replican al reconectar
- **Cache de estado**: el líder cachea disponibilidad de estaciones; las apps consultan sin molestar a cada estación

## Bugs conocidos
1. **Lock distribuido**: `cola_pendientes` no se puebla correctamente en alquiler; `estacion_id=0` en `AdministradorRed::encolar_operacion`; encolados no se notifican por TCP al líder (no hay `addr_tcp_estacion`)
2. **Sync post-Bully**: `recuperar_estado_global` solo mergea logs, no sincroniza `GestorRegistro` (registro de estaciones)
3. **Redundant election**: `IniciarEleccion` se dispara por `notify_later` Y por `manejar_eleccion_recibida`, sin check de `en_eleccion`; node 2 puede iniciar una segunda elección después de que el líder ya fue electo

## Fixes recientes
- `handle_quien_es_lider` ya no devuelve `self.id` cuando `id_lider` es `None`; se inicializa al ID más alto conocido al arrancar
- `RegistrarEstacion`/`NotificarEstadoEstacion` se reenvían al líder real si el nodo actual no lo es; también se procesan localmente si `id_lider == Some(self.id)` (antes del Bully)
- Bully Ok payload ahora incluye `{"id": <remitente>}` para que el receptor pueda identificar quién respondió (antes se intentaba lookup por handler, fallaba)
- Output de estaciones en `AppUsuario` incluye coordenadas

## Scripts
- `run_demo.sh` — orquestador completo
- `run_banco.sh`, `run_coordinador.sh`, `run_estacion.sh`, `run_app_usuario.sh` — individuales
- `run_coordinadores.sh`, `run_estaciones.sh` — batch local

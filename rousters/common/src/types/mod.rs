/// Cobro pendiente de una tarjeta.
pub mod cobro_pendiente;
/// Coordenadas geográficas.
pub mod coordenadas;
/// Cola de espera de una operación.
pub mod en_espera;
/// Entrada del log de operaciones.
pub mod entrada_log;
/// Estado de una bicicleta (libre/en uso).
pub mod estado_bici;
/// Estado extendido de una bicicleta.
pub mod estado_bicicleta;
/// Estado de un slot (libre/ocupado).
pub mod estado_slot;
/// Estado completo de los slots de una estación.
pub mod estado_slots_estacion;
/// Estado de una transacción.
pub mod estado_transaccion;
/// Información de una estación.
pub mod info_estacion;
/// Disponibilidad de una estación para consultas.
pub mod info_estacion_disponibilidad;
/// Estación registrada en el coordinador.
pub mod info_estacion_registrada;
/// Información de un nodo del clúster.
pub mod info_nodo;
/// Préstamo activo de una bicicleta.
pub mod info_prestamo;
/// Holder del lock distribuido.
pub mod lock_holder;
/// Operación pendiente de replicar.
pub mod operacion_pendiente;
/// Préstamo activo (variante interna).
pub mod prestamo_activo;
/// Rol de un nodo en el clúster.
pub mod rol_nodo;
/// Tipo de evento en el log.
pub mod tipo_evento;
/// Transacción financiera.
pub mod transaccion;

pub use cobro_pendiente::CobroPendiente;
pub use coordenadas::Coordenadas;
pub use en_espera::EnEspera;
pub use entrada_log::EntradaLog;
pub use estado_bici::EstadoBici;
pub use estado_bicicleta::EstadoBicicleta;
pub use estado_slot::EstadoSlot;
pub use estado_slots_estacion::EstadoSlotsEstacion;
pub use estado_transaccion::EstadoTransaccion;
pub use info_estacion::InfoEstacion;
pub use info_estacion_disponibilidad::InfoEstacionDisponibilidad;
pub use info_estacion_registrada::InfoEstacionRegistrada;
pub use info_nodo::InfoNodo;
pub use info_prestamo::InfoPrestamo;
pub use lock_holder::LockHolder;
pub use operacion_pendiente::OperacionPendiente;
pub use prestamo_activo::PrestamoActivo;
pub use rol_nodo::RolNodo;
pub use tipo_evento::TipoEvento;
pub use transaccion::Transaccion;

// Serialización de los mensajes de Kafka (el equivalente a key.serializer y
// value.serializer de application.yml en Spring).
//
// Formato elegido: JSON en UTF-8, el mismo que ya usaba RabbitMQ. Con eso los
// dos transportes llevan exactamente el mismo mensaje, el worker reutiliza su
// lógica de dominio sin traducir nada, y Kafka-UI muestra el contenido legible
// sin necesitar un Schema Registry.
//
// El contrato del payload no se valida aquí: de eso se encarga
// events/eventSchemas.js (DTOs con zod) antes de llamar a estas funciones.

// La key viaja como texto plano: es lo que Kafka usa para elegir partición,
// así que tiene que ser un valor corto y estable (acá, el id del pedido).
export function serializarClave(clave) {
  return clave === null || clave === undefined ? null : String(clave);
}

export function serializarValor(valor) {
  return Buffer.from(JSON.stringify(valor), "utf8");
}

export function deserializarValor(buffer) {
  return JSON.parse(buffer.toString("utf8"));
}

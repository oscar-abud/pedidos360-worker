# Clúster Kafka — Pedidos360

Arquitectura **Zookeeper + 3 brokers + Kafka-UI** con docker-compose. Está pensado para
levantarse **en la máquina de quien clone el repositorio**: no hace falta ningún servicio en
la nube ni ninguna cuenta para que funcione.

Kafka no reemplaza a RabbitMQ: lo complementa. RabbitMQ conserva el trabajo transaccional
(notificaciones, tickets, reintentos, DLQ) y Kafka toma el **stream analítico**, donde hacen
falta retención, relectura por offset y varios consumer groups leyendo lo mismo.

| Servicio | Contenedor | Puerto host | Uso |
|---|---|---|---|
| zookeeper | `pedidos360-zookeeper` | 2181 | Coordinación del clúster |
| kafka1 | `pedidos360-kafka1` | 9092 | Broker 1 (listener EXTERNAL) |
| kafka2 | `pedidos360-kafka2` | 9094 | Broker 2 |
| kafka3 | `pedidos360-kafka3` | 9096 | Broker 3 |
| kafka-ui | `pedidos360-kafka-ui` | 8080 | Administración de brokers y tópicos |

Ninguno choca con los puertos ya usados por el proyecto: 4000 (back), 4100 (worker),
4200 (rabbit-admin), 4300 (kafka-admin), 5173 (front), 5672/5673/15672 (RabbitMQ).

## Levantarlo

Lo único que se necesita es **Docker Desktop** (o Docker Engine) y ~3 GB de RAM libres:
3 brokers con heap de 512 MB más Zookeeper y la UI. Si tu máquina va justa, baja
`KAFKA_HEAP_OPTS` a `-Xmx256m` en el compose.

```bash
git clone https://github.com/oscar-abud/pedidos360-worker.git
cd pedidos360-worker/docker/kafka-cluster
cp .env.example .env       # ya viene con KAFKA_EXTERNAL_HOST=localhost
docker compose up -d
docker compose ps          # los 5 contenedores deben quedar "healthy"

# Verificar que los 3 brokers se ven entre sí
docker exec pedidos360-kafka1 kafka-broker-api-versions \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 | grep -c "id:"
```

Kafka-UI queda en <http://localhost:8080> con el usuario y la clave del `.env`.

Luego, desde `pedidos360-kafka-admin`, crear la topología de tópicos:

```bash
pnpm topics:bootstrap
```

Es idempotente: se puede correr las veces que haga falta y deja el clúster en el mismo
estado.

## Conexión de los servicios

En el `.env` del back y del worker (ya viene así en sus `.env.example`):

```bash
KAFKA_ENABLED=true
KAFKA_BROKERS=localhost:9092,localhost:9094,localhost:9096
```

Se pasan los tres brokers para que el cliente tenga de dónde pedir metadata aunque uno esté
caído. No hace falta que respondan todos: basta con uno.

`KAFKA_ENABLED=false` deja el back y el worker funcionando **solo con RabbitMQ**, igual que
antes de la EP5 y sin un solo intento de conexión a Kafka. Es el valor que se usa en los
despliegues de Render, donde este clúster no existe.

## Qué pasa si se cae un broker

Los tópicos se crean con **replication factor 3** y **min.insync.replicas 2**, y los
productores escriben con `acks=all`. Con un broker caído quedan 2 réplicas en sincronía, que
es justo el mínimo: el sistema **sigue produciendo y consumiendo sin perder mensajes**, y
Kafka elige un nuevo líder para las particiones que lideraba el nodo caído.

```bash
docker compose stop kafka2    # el flujo sigue funcionando
docker compose up -d          # el ISR vuelve a 3 en segundos
```

Para volver a levantar todo usa siempre `docker compose up -d`, no
`docker compose start`: `start` arranca los contenedores sin esperar a que sus
dependencias estén *healthy*, así que Kafka-UI puede abortar si los brokers
tardan unos segundos de más.

Si cayeran dos brokers a la vez, las escrituras se rechazarían (no habría forma de cumplir
`min.insync.replicas=2`) en lugar de aceptarlas y perderlas en silencio.

## Opcional: levantarlo en una EC2

El clúster funciona igual en un servidor remoto; lo único que cambia es la dirección que los
brokers anuncian y quién puede alcanzarla.

1. Instancia con **4 GB de RAM (t3.medium)**. La EC2 de RabbitMQ (1 GB) no sirve.
2. En el `.env`: `KAFKA_EXTERNAL_HOST=<IP pública de esa EC2>`.
3. En el back y el worker: `KAFKA_BROKERS=<IP-EC2>:9092,<IP-EC2>:9094,<IP-EC2>:9096`.

El clúster usa **PLAINTEXT** (los brokers no piden autenticación), así que toda la
protección es el Security Group:

| Puerto | Origen |
|---|---|
| 9092, 9094, 9096 | **Solo tu IP** (`<tu-ip>/32`) |
| 8080 | **Solo tu IP** |
| 2181 | Nadie (uso interno de Docker) |
| 22 | Solo tu IP |

Consecuencia: los servicios desplegados en **Render no podrían conectarse** aunque abrieras
el puerto, porque Render no entrega una IP de salida fija en el plan gratuito. Para eso
habría que añadir SASL/PLAIN a los listeners en lugar de filtrar por IP.

# Imagen del worker de Pedidos360.
#
# El worker es un CONSUMIDOR: no recibe tráfico HTTP salvo /health. Por eso
# necesita vivir en un proceso de larga duración que nunca se suspenda — que es
# justo lo que un plan gratuito de PaaS no garantiza.
#
# Se construye en la EC2, donde corre en la misma red Docker que los brokers y
# les habla por el listener INTERNO (kafka1:29092), sin salir de la instancia.
#
#   docker compose up -d --build
FROM node:24-alpine

# pnpm viene por corepack. Se fija la versión del lockfile (v9.0) para que la
# instalación en la imagen sea idéntica a la de desarrollo.
RUN corepack enable && corepack prepare pnpm@11.28.5 --activate

WORKDIR /app

# El manifiesto primero: esta capa solo se reconstruye si cambian las
# dependencias, no cada vez que tocas el código.
COPY package.json pnpm-lock.yaml ./
RUN pnpm install --prod --frozen-lockfile

COPY src ./src

# Solo para /health. No se publica al exterior: el Security Group no lo expone
# y el worker no necesita que nadie le llame.
EXPOSE 4100

# node directo, sin pnpm de por medio: un proceso menos entre Docker y la app,
# y así el SIGTERM de `docker stop` llega al servidor, que ya tiene su apagado
# ordenado (cierra RabbitMQ y Kafka antes de salir).
CMD ["node", "src/server.js"]

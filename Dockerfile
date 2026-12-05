FROM node:22-alpine

WORKDIR /app

# 本项目零第三方依赖，直接拷贝源码即可
COPY package.json ./
COPY src ./src
COPY public ./public

ENV NODE_ENV=production \
    PORT=8080 \
    SNAPSHOT_DIR=/data/snapshots

RUN mkdir -p /data/snapshots
VOLUME ["/data/snapshots"]

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=5s --start-period=8s --retries=5 \
  CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1

CMD ["node", "src/main.js"]

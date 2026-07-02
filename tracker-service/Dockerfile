FROM node:20-alpine AS builder
WORKDIR /app
COPY package.json package-lock.json* ./
COPY shared/package.json ./shared/
COPY tracker-service/package.json ./tracker-service/
RUN npm install --workspace=shared --workspace=tracker-service 2>/dev/null || npm install
COPY shared ./shared
COPY tracker-service ./tracker-service
RUN npm run build -w shared && npm run build -w tracker-service

FROM node:20-alpine
WORKDIR /app
COPY --from=builder /app/package.json ./
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/shared ./shared
COPY --from=builder /app/tracker-service ./tracker-service
COPY database ./database
WORKDIR /app/tracker-service
EXPOSE 4000
CMD ["sh", "-c", "node ../database/migrate.js && node dist/index.js"]

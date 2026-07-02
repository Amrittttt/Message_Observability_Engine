FROM node:20-alpine AS builder
WORKDIR /app
COPY package.json package-lock.json* ./
COPY shared/package.json ./shared/
COPY gateway/package.json ./gateway/
RUN npm install --workspace=shared --workspace=gateway 2>/dev/null || npm install
COPY shared ./shared
COPY gateway ./gateway
RUN npm run build -w shared && npm run build -w gateway

FROM node:20-alpine
WORKDIR /app
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/shared ./shared
COPY --from=builder /app/gateway ./gateway
WORKDIR /app/gateway
EXPOSE 3000
CMD ["node", "dist/index.js"]

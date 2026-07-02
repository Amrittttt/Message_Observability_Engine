FROM node:20-alpine AS builder
WORKDIR /app
COPY package.json package-lock.json* ./
COPY shared/package.json ./shared/
COPY backend/package.json ./backend/
RUN npm install --workspace=shared --workspace=backend 2>/dev/null || npm install
COPY shared ./shared
COPY backend ./backend
RUN npm run build -w shared && npm run build -w backend

FROM node:20-alpine
WORKDIR /app
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/shared ./shared
COPY --from=builder /app/backend ./backend
WORKDIR /app/backend
EXPOSE 4001
CMD ["node", "dist/index.js"]

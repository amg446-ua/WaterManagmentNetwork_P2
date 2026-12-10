FROM node:20-alpine
WORKDIR /app/WM_Frontend
COPY WM_Frontend/package*.json ./
RUN npm ci --omit=dev
COPY WM_Frontend/ ./
CMD ["node", "server.js"]
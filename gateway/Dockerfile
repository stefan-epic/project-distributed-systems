# Build from the repository root: docker build -f gateway/Dockerfile .
FROM node:24-alpine
WORKDIR /app
COPY package.json package-lock.json ./
COPY shared/package.json shared/
COPY store/package.json store/
COPY gateway/package.json gateway/
RUN npm ci --omit=dev --ignore-scripts
COPY shared shared
COPY gateway/src gateway/src
ENV NODE_ENV=production PORT=8080 HOST=0.0.0.0
EXPOSE 8080
HEALTHCHECK --interval=2s --timeout=2s --start-period=3s --retries=10   CMD wget -q -O - http://127.0.0.1:8080/health > /dev/null || exit 1
CMD ["node", "gateway/src/main.ts"]

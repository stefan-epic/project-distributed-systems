# Build from the repository root: docker build -f store/Dockerfile .
FROM node:24-alpine
RUN apk add --no-cache iproute2-tc
WORKDIR /app
COPY package.json package-lock.json ./
COPY shared/package.json shared/
COPY store/package.json store/
COPY gateway/package.json gateway/
RUN npm ci --omit=dev --ignore-scripts
COPY shared shared
COPY store/src store/src
ENV NODE_ENV=production PORT=7000 HOST=0.0.0.0
EXPOSE 7000
HEALTHCHECK --interval=2s --timeout=2s --start-period=3s --retries=10   CMD wget -q -O - http://127.0.0.1:7000/health > /dev/null || exit 1
CMD ["node", "store/src/main.ts"]

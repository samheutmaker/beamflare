FROM erlang:29-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates git nodejs npm \
    && rm -rf /var/lib/apt/lists/*

# Install tsbeam release binary (Linux x86_64 / arm64)
ARG TARGETARCH
RUN ARCH=$([ "$TARGETARCH" = "arm64" ] && echo "aarch64" || echo "x86_64") && \
    curl -fsSL "https://github.com/ifharry/tsbeam/releases/download/v0.1.0/tsbeam-v0.1.0-${ARCH}-unknown-linux-gnu.tar.gz" \
    | tar -xz -C /usr/local --strip-components=0

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci

COPY . .

EXPOSE 8787 4369 9100-9110
CMD ["tsbeam", "run", "src/server.ts"]

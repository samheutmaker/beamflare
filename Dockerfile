FROM erlang:29-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates git nodejs npm gcc libc6-dev pkg-config \
    libssl-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

# 1. Install tsbeam compiler binary (Linux x86_64 / arm64)
ARG TARGETARCH
RUN ARCH=$([ "$TARGETARCH" = "arm64" ] && echo "aarch64" || echo "x86_64") && \
    curl -fsSL "https://github.com/ifharry/tsbeam/releases/download/v0.1.0/tsbeam-v0.1.0-${ARCH}-unknown-linux-gnu.tar.gz" \
    | tar -xz -C /usr/local --strip-components=0

# 2. Bake patched tsbeam Erlang runtime (ES2024 fixes, UTF-16 cache, DataView RangeError, SQL CASE WHEN)
#    and build the native C NIF (`tsbeam_nif.so`)
ARG TSBEAM_RUNTIME_REPO=https://github.com/samheutmaker/tsbeam.git
ARG TSBEAM_RUNTIME_REF=fix/es2024-symbols-typedarray-and-runtime-perf
RUN git clone --depth 1 --branch "${TSBEAM_RUNTIME_REF}" "${TSBEAM_RUNTIME_REPO}" /tmp/tsbeam-src && \
    mv /tmp/tsbeam-src/runtime /opt/tsbeam-runtime && \
    rm -rf /tmp/tsbeam-src && \
    chmod +x /opt/tsbeam-runtime/nif/build_nif.sh && \
    (/opt/tsbeam-runtime/nif/build_nif.sh || true)

ENV TSBEAM_RUNTIME_DIR=/opt/tsbeam-runtime

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci

COPY . .

RUN mkdir -p /data

EXPOSE 8787 4369 9100-9110
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8787/__beamflare/status >/dev/null || exit 1

CMD ["tsbeam", "run", "src/server.ts"]

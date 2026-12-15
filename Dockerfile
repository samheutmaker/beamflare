# Stage 1: Build native sunbeam 0.2.0 compiler binary (Linux x86_64 / arm64)
FROM rust:1-slim-bookworm AS sunbeam-builder
RUN apt-get update && apt-get install -y --no-install-recommends git pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
ARG SUNBEAM_REPO=https://github.com/ifharry/sunbeam.git
ARG SUNBEAM_REF=main
RUN git clone --depth 1 --branch "${SUNBEAM_REF}" "${SUNBEAM_REPO}" /sunbeam-src
RUN cd /sunbeam-src && cargo build --release --bin sunbeam

# Stage 2: OTP 29 BEAM runtime + sunbeam native C NIF + beamflare
FROM erlang:29-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates git nodejs npm gcc libc6-dev pkg-config \
    libssl-dev zlib1g-dev libsqlite3-0 libdeflate0 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=sunbeam-builder /sunbeam-src/target/release/sunbeam /usr/local/bin/sunbeam
COPY --from=sunbeam-builder /sunbeam-src/runtime /opt/sunbeam-runtime

RUN chmod +x /opt/sunbeam-runtime/nif/build_nif.sh && \
    (/opt/sunbeam-runtime/nif/build_nif.sh --force || true)

ENV SUNBEAM_RUNTIME_DIR=/opt/sunbeam-runtime

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci

COPY . .

RUN mkdir -p /data

EXPOSE 8787 4369 9100-9110
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8787/__beamflare/status >/dev/null || exit 1

CMD ["sunbeam", "run", "src/server.ts"]

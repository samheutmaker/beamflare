# Stage 1: Build native sunbeam 0.2.0 compiler binary (Linux x86_64 / arm64)
FROM rust:1.86-slim-bookworm AS sunbeam-builder
RUN apt-get update && apt-get install -y --no-install-recommends git pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
ARG SUNBEAM_REPO=https://github.com/ifharry/sunbeam.git
ARG SUNBEAM_REF=main
RUN git clone --depth 1 --branch "${SUNBEAM_REF}" "${SUNBEAM_REPO}" /sunbeam-src
# Apply PR #8 escape-analysis fix if not yet on ref
RUN python3 -c '
p = "/sunbeam-src/crates/sunbeam-codegen/src/direct.rs"
s = open(p).read()
s = s.replace("map_or(true, |e| expr_uses_tracked_safely(e, func, tracked, false))", "map_or(true, |e| expr_uses_tracked_safely(e, func, tracked, true))")
old = "IrAssignTarget::CellCapture(_) => true,\n                IrAssignTarget::Member"
new = "IrAssignTarget::CellCapture(_) => true,\n                IrAssignTarget::Local(lid) | IrAssignTarget::CellLocal(lid) => !matches!(tracked, TrackedRef::Local(tl) if *lid == tl),\n                IrAssignTarget::Member"
if "TrackedRef::Local(tl)" not in s:
    s = s.replace(old, new)
open(p, "w").write(s)
' 2>/dev/null || true
RUN cd /sunbeam-src && cargo build --release --bin sunbeam

# Stage 2: OTP 29 BEAM runtime + sunbeam native C NIF + beamflare
FROM erlang:29-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates git nodejs npm gcc libc6-dev pkg-config \
    libssl-dev zlib1g-dev \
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

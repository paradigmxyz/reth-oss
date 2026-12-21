# syntax=docker/dockerfile:1
FROM rust:1.100-trixie AS build
WORKDIR /app
COPY .github/scripts/install_llvm_ubuntu.sh /tmp/install_llvm.sh
RUN /tmp/install_llvm.sh && apt-get install -y --no-install-recommends cmake libclang-dev m4 pkg-config

COPY . .
ARG EXAMPLE=""
ARG VERGEN_GIT_SHA
ENV VERGEN_IDEMPOTENT=0 \
    VERGEN_GIT_DIRTY=false \
    RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
# Keep the node build independent of the example's dev dependencies.
RUN --mount=type=cache,target=/app/target \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    set -eu; \
    cargo build --release --locked --bin reth; \
    install -D target/release/reth /out/reth; \
    if [ -n "$EXAMPLE" ]; then \
        cargo build --release --locked -p reth-node-ethereum --example "$EXAMPLE"; \
        install "target/release/examples/$EXAMPLE" /out/; \
    fi

FROM debian:trixie-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE-* ./
COPY LICENSES ./LICENSES
EXPOSE 30303 30303/udp 9001 8545 8546 8551
ENTRYPOINT ["/usr/local/bin/reth"]

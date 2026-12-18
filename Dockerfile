# Minimal Rust port of the LMCache MP coordinator, for a stall experiment.
# Only the Rust binary goes into the final image.
FROM --platform=linux/amd64 rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release && cp target/release/lmcache /lmcache

FROM --platform=linux/amd64 debian:bookworm-slim
COPY --from=build /lmcache /opt/venv/bin/lmcache
ARG RUNTIME=multi
ENV COORD_RUNTIME=${RUNTIME}
USER 1000
CMD ["/opt/venv/bin/lmcache", "coordinator"]

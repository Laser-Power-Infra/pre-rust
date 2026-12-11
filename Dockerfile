FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# glibc + CA certs + tzdata, no shell or package manager.
FROM gcr.io/distroless/cc-debian12
WORKDIR /app
COPY --from=build /src/target/release/pre_rust /app/pre_rust
# audit-report.csv = pull_all's endpoint list. data/ and outputs are rebuilt by each sync.
COPY audit-report.csv viewer.html ./
# Fewer malloc arenas = lower resident memory; the app is single-threaded anyway.
ENV MALLOC_ARENA_MAX=2
EXPOSE 8090
CMD ["/app/pre_rust"]

FROM rust:1.94-alpine AS build
RUN apk add --no-cache musl-dev cmake make perl
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM scratch
COPY --from=build /build/target/release/lobby-server /lobby-server
USER 65534:65534
EXPOSE 9080
ENTRYPOINT ["/lobby-server"]

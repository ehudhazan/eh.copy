FROM rust:alpine AS build
RUN apk add --no-cache musl-dev gcc
WORKDIR /src
COPY . .
ENV RUSTFLAGS="-C target-feature=+crt-static"
RUN cargo build --release --target x86_64-unknown-linux-musl -p ehc-cli

FROM gcr.io/distroless/static-debian12
ENV TERM=xterm-256color
COPY --from=build /src/target/x86_64-unknown-linux-musl/release/ehcopy /ehcopy
ENTRYPOINT ["/ehcopy"]

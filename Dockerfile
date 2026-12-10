# Deploy image for homelab-tf applications/strata-router.tf, which builds this
# on each host's daemon. No dependencies, so the builder is a bare rustc over
# src/main.rs; the runtime is plain alpine. (The nix flake builds the same
# source for local dev; nix itself is not needed to deploy.)
FROM rust:1-alpine AS build
COPY src/ /src/
RUN rustc -O --edition 2021 /src/main.rs -o /llmrouter

FROM alpine:3.21
COPY --from=build /llmrouter /usr/local/bin/llmrouter
EXPOSE 8180
ENTRYPOINT ["/usr/local/bin/llmrouter"]

# The image i3cm-shipper: the backup drone as one static program, nothing else.
#
# Build from this directory (the build context is shipper/):
#
#   epoch=$(git log -1 --format=%ct)
#   podman build -f Dockerfile --timestamp "$epoch" \
#     --build-arg SOURCE_DATE_EPOCH="$epoch" \
#     --build-arg CREATED="$(date -u -d "@$epoch" +%Y-%m-%dT%H:%M:%SZ)" \
#     --build-arg REVISION="$(git rev-parse HEAD)" \
#     --build-arg VERSION="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)" \
#     -t i3cm-shipper .
#
# What the image is made for (the container of a drone deployment):
#
# * the program at /i3cm/i3cm-drone; the deployment starts it as
#   `/i3cm/i3cm-drone --server http://kern:8480 --token-file /run/secrets/token`
#   (no command means `run`; no --config means: as a drone, configuration from the kernel);
# * user 10001, a read-only root file system, /tmp as a small tmpfs that the program does not
#   use; it writes only below /data (state/, keys/, signing.key);
# * the roots of the system CAs at /etc/ssl/certs/ca-certificates.crt; an own CA comes as the
#   secret ca-bundle and is added to them.
#
# The program is PID 1 of its container: SIGTERM and SIGINT end it at the next safe point (between
# two rounds) with exit 0; a round still running 20 s after the signal (--stop-grace) is cut off.
# The image sets no ENTRYPOINT, so the fixed command of the deployment runs as it is given.
# By hand: `podman run ... i3cm-shipper /i3cm/i3cm-drone run --config /etc/i3cm-shipper.toml ...`.
#
# Each platform is built natively (or under emulation): the build stage runs on the target
# platform and produces a static musl binary.

# Official Rust image (Alpine, musl), pinned by the digest of its multi-platform index.
ARG RUST_IMAGE=docker.io/library/rust:1.99.1-alpine3.22@sha256:9a744dc47d1ac2a7d17fc3cedfc8b4928b1696dfcba3274ab25bfb40988a9ff0

FROM ${RUST_IMAGE} AS build
ARG SOURCE_DATE_EPOCH=0

# C parts of the dependencies (TLS, compression) and the CA roots for the image.
RUN apk add --no-cache build-base cmake perl linux-headers ca-certificates

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo fetch --locked
RUN set -eu; \
    target="$(uname -m)-unknown-linux-musl"; \
    case "$target" in \
      x86_64-unknown-linux-musl|aarch64-unknown-linux-musl) ;; \
      *) echo "unsupported platform: $target" >&2; exit 1 ;; \
    esac; \
    RUSTFLAGS="-C target-feature=+crt-static --remap-path-prefix=/src=/build --remap-path-prefix=/usr/local/cargo=/cargo" \
      cargo build --release --frozen --bin i3cm-shipper --target "$target"; \
    mkdir -p /rootfs/i3cm /rootfs/etc/ssl/certs /rootfs/data /rootfs/tmp; \
    install -m 0755 "target/$target/release/i3cm-shipper" /rootfs/i3cm/i3cm-drone; \
    install -m 0444 /etc/ssl/certs/ca-certificates.crt /rootfs/etc/ssl/certs/ca-certificates.crt; \
    chmod 0755 /rootfs/i3cm /rootfs/etc /rootfs/etc/ssl /rootfs/etc/ssl/certs; \
    chmod 1777 /rootfs/tmp; \
    chown 10001:10001 /rootfs/data; \
    chmod 0700 /rootfs/data; \
    find /rootfs -exec touch -h -d "@${SOURCE_DATE_EPOCH}" {} +

FROM scratch

ARG VERSION=0.0.0-dev
ARG REVISION
ARG CREATED

LABEL org.opencontainers.image.title="i3cm-shipper" \
      org.opencontainers.image.description="Backup drone of i3cm: ships the kernel's backup routes to S3-compatible targets with Object Lock" \
      org.opencontainers.image.source="https://github.com/i3cm-org/i3cm-backup" \
      org.opencontainers.image.url="https://github.com/i3cm-org/i3cm-backup" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.base.name="scratch"

COPY --from=build /rootfs/ /

ENV PATH=/i3cm \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    RUST_LOG=info
USER 10001:10001
WORKDIR /data
CMD ["/i3cm/i3cm-drone", "--help"]

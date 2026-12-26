# The Dexa Engine image (ADR 0126 item 8): the `dexaflow-engine` binary on
# distroless, one image per Dexaflow release, published by
# .github/workflows/release-engine.yaml. Nothing in Dexaflow pulls it yet: no
# chart value and no default points at it.
#
# Build from the repository root, with engine/ as the context:
#   docker build -f engine/Dockerfile -t dexaflow-engine engine
#   docker run --rm dexaflow-engine --version
#
# ── Toolchain ───────────────────────────────────────────────────────────────
#
# The compiler is the one engine/rust-toolchain.toml pins, read from that file
# here, so a toolchain bump is one edit and the image cannot drift from what
# the Rust CI tests. The `rust` base below only provides rustup, gcc and the
# C library headers the linker needs; it may lag behind a new toolchain by a
# few days, which is why its own compiler is not used.
#
# ── Dependencies in the binary ──────────────────────────────────────────────
#
# The binary is built with cargo-auditable, which embeds the crate list in a
# section of the executable. Trivy and syft read it, so the release scan gates
# on the Rust dependencies and the SBOM lists them. Without it a Rust binary is
# opaque to both, and the image scan would only see the six distroless
# packages.
#
# cargo-auditable is pinned to an exact version, written in the
# `cargo install` line below, with `--locked` so its own dependencies come
# from its lock file. Dependabot does not read that line: whoever bumps
# engine/rust-toolchain.toml checks for a newer cargo-auditable in the same
# pull request.

# Debian 13 (trixie) on both stages, so the glibc the binary links against is
# the one distroless cc-debian13 ships.
FROM rust:1-slim-trixie AS build

WORKDIR /src

# The toolchain first, so its layer survives source edits.
COPY rust-toolchain.toml /toolchain/rust-toolchain.toml
RUN set -eux; \
	channel="$(sed -n 's/^channel = "\(.*\)"$/\1/p' /toolchain/rust-toolchain.toml)"; \
	test -n "$channel"; \
	rustup toolchain install "$channel" --profile minimal; \
	rustup default "$channel"; \
	cargo install --locked cargo-auditable@0.7.8

COPY . .

# VERSION is the Dexaflow release without the leading v; the binary reports it
# with `--version` (crates/dexaflow-engine/src/lib.rs reads DEXAFLOW_VERSION at
# compile time). A build without it reports `dev`.
#
# RUSTUP_TOOLCHAIN overrides rust-toolchain.toml for this one command: the file
# also lists clippy, rustfmt and llvm-tools for development, and rustup would
# download them here for nothing. The channel is the same one.
ARG VERSION=dev
RUN set -eux; \
	RUSTUP_TOOLCHAIN="$(sed -n 's/^channel = "\(.*\)"$/\1/p' /toolchain/rust-toolchain.toml)"; \
	export RUSTUP_TOOLCHAIN; \
	DEXAFLOW_VERSION="${VERSION}" cargo auditable build --release --locked --bin dexaflow-engine; \
	mkdir -p /out; \
	cp target/release/dexaflow-engine /out/dexaflow-engine; \
	/out/dexaflow-engine --version

# Distroless cc, Debian 13: glibc, libgcc and a CA bundle, no shell and no
# package manager. The static variant the server and migrate images use has no
# glibc, and a musl build would trade the allocator the data path needs for a
# smaller image.
FROM gcr.io/distroless/cc-debian13:nonroot

LABEL org.opencontainers.image.source="https://github.com/dexadata/dexaflow"
LABEL org.opencontainers.image.description="Dexa Engine, the native runtime of Dexaflow (experimental)"
LABEL org.opencontainers.image.licenses="Apache-2.0"

COPY --from=build /out/dexaflow-engine /usr/local/bin/dexaflow-engine

# 65532 numerically, not `nonroot` by name: a PodSecurity `restricted`
# namespace checks runAsNonRoot against a numeric UID.
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/dexaflow-engine"]
CMD ["--version"]

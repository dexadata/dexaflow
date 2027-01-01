# Dexaflow task base image.
#
# A DAG image is built FROM this base (ADR 0003): it provides the leoflow-agent
# (PID 1, talks gRPC to the control plane) and the leoflow_runtime Python helper
# (runs the user callable, bridges XCom). The DAG author adds their code and
# Python dependencies on top.
#
# Build from the repository root so both the Go source and runtime/python are in
# context:
#   docker build -f runtime/Dockerfile \
#     --build-arg PYTHON_VERSION=3.11 -t leoflow-base:py3.11 .
#
# PYTHON_VERSION selects the interpreter (3.11 / 3.12 / 3.13). The list
# is not authoritative here: internal/domain/schemas/leoflow-yaml-schema.json's
# python_version enum is, and scripts/check-python-runtime-matrix.sh fails this
# comment when it falls behind. 3.10 was retired after its upstream EOL (#1447).

# GO_VERSION is not authoritative here either: go.mod's `toolchain` line is the
# source of truth for the toolchain, and scripts/check-go-toolchain-pin.sh fails
# this default when it falls behind (#1036).
ARG GO_VERSION=1.26.12
ARG PYTHON_VERSION=3.11
# RUNTIME_VARIANT picks the published image: `base` (the default, the image
# every DAG image starts FROM) or `data`, the base plus the connector providers
# and dbt of runtime/data/requirements.txt, for a
# platform that runs DAGs on the runtime as is, with no image build (engine
# source mode). `data` is built for PYTHON_VERSION 3.11 only: its lock is.
ARG RUNTIME_VARIANT=base
# ENGINE_IMAGE is where the Dexa Engine binary comes from (#3046): the
# `engine-build` stage below by default, which builds it from engine/ at the
# same commit as the agent, or an image that holds the same binary at
# /usr/local/bin/dexaflow-engine, such as the engine image of the same release
# (ghcr.io/dexadata/dexaflow-engine:X.Y.Z), to skip the Rust build.
ARG ENGINE_IMAGE=engine-build

# ── Stage 1: build the static agent binary ───────────────────────────────────
# Deliberately still bookworm while stage 2 is trixie: do not "fix" the
# inconsistency without re-reading this. Nothing from this stage reaches a task
# pod: the only thing copied out is /out/leoflow-agent, built CGO_ENABLED=0, so
# it links no glibc and no OpenSSL from here. Go does not use OpenSSL at all
# (crypto/tls is pure Go), and crypto/x509 reads the FINAL image's trust store,
# not this one's. So this stage's suite changes the build environment only,
# never what a user runs: a different risk class from stage 2, and a change
# worth making on its own evidence rather than as a rider on a user-facing one.
#
# What keeps it current is the Go pin, not Debian's support calendar. GO_VERSION
# is pinned to a PATCH release, so this image is whatever docker-library/golang
# published for that exact tag: a Debian security update never reaches it in
# place, and Debian 12's remaining LTS window buys it nothing. Every bump of
# GO_VERSION pulls a freshly built image with a current package set: that is
# the whole refresh mechanism, and it runs on the Go release cadence. The move
# off bookworm therefore becomes forced, not optional, on the first GO_VERSION
# bump after upstream stops publishing a `-bookworm` variant.
FROM golang:${GO_VERSION}-bookworm AS agent-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Stamp the agent with version/commit/date, exactly as the release binaries are
# (Makefile LDFLAGS). Without this the baked agent reports empty version/commit,
# so `leoflow-agent version` in a task pod is untraceable to a commit and a
# control-plane↔agent version skew is undiagnosable. Defaults keep a local/source
# build meaningful; the release passes the real values as build-args.
ARG VERSION=dev
ARG GIT_COMMIT=none
ARG BUILD_DATE=unknown
RUN CGO_ENABLED=0 go build -trimpath \
	-ldflags="-s -w -X 'github.com/dexadata/dexaflow/internal/version.version=${VERSION}' -X 'github.com/dexadata/dexaflow/internal/version.gitCommit=${GIT_COMMIT}' -X 'github.com/dexadata/dexaflow/internal/version.buildDate=${BUILD_DATE}'" \
	-o /out/dexaflow-agent ./cmd/dexaflow-agent

# ── Stage 2: the Dexa Engine binary (#3046) ─────────────────────────────────
# The same build as engine/Dockerfile: the toolchain engine/rust-toolchain.toml
# pins, cargo-auditable so the image scan sees the Rust crates, and the
# release's version without its leading v. The binary goes to the place the
# agent looks for it with no DEXAFLOW_ENGINE_BINARY (`dexaflow-engine` on
# PATH). DEXAFLOW_ENGINE_BASH and the stream task kind stay off by default,
# so a task runs as before; only the image grows by the binary.
FROM rust:1-slim-trixie AS engine-build
WORKDIR /src
COPY engine/rust-toolchain.toml /toolchain/rust-toolchain.toml
RUN set -eux; \
	channel="$(sed -n 's/^channel = "\(.*\)"$/\1/p' /toolchain/rust-toolchain.toml)"; \
	test -n "$channel"; \
	rustup toolchain install "$channel" --profile minimal; \
	rustup default "$channel"; \
	cargo install --locked cargo-auditable@0.7.8
COPY engine/ .
ARG VERSION=dev
RUN set -eux; \
	RUSTUP_TOOLCHAIN="$(sed -n 's/^channel = "\(.*\)"$/\1/p' /toolchain/rust-toolchain.toml)"; \
	export RUSTUP_TOOLCHAIN; \
	DEXAFLOW_VERSION="${VERSION#v}" cargo auditable build --release --locked --bin dexaflow-engine; \
	install -D -m 0755 target/release/dexaflow-engine /usr/local/bin/dexaflow-engine; \
	rm -rf target; \
	/usr/local/bin/dexaflow-engine --version

# The tag is in ENGINE_IMAGE: a stage name by default, or an image the build
# names with its version.
# hadolint ignore=DL3006
FROM ${ENGINE_IMAGE} AS engine

# ── Stage 3: runtime base ─────────────────────────────────────────────────────
# Debian 13 (trixie). The suite is pinned explicitly rather than left implicit
# so a base-image move is a reviewable diff, not a silent consequence of
# upstream retagging.
#
# The reason it is trixie and not bookworm is OpenSSL, not the Debian release
# calendar on its own. `python:3.x-slim` links CPython's `ssl` module against
# the SYSTEM OpenSSL, so every TLS call a task makes: every provider hitting an
# API, every `requests` call, every warehouse driver: terminates in this
# image's libssl. bookworm ships OpenSSL 3.0.x, whose UPSTREAM support ended
# 2026-09-07; trixie ships 3.5.x, supported to 2030-04-08. Debian 12 also left
# regular security support on 2026-06-11 and is now oldstable under the LTS
# team's narrower, best-effort scope, while Debian 13 has full Security Team
# support to 2028-08-09.
#
# Note that this suite is also what a user's `system_packages:` resolves
# against: the compiler emits `apt-get install` into the generated DAG image
# (internal/cli/compile_build.go), so the package versions a DAG gets move with
# this line. That makes it a user-visible change, not an internal one.
FROM python:${PYTHON_VERSION}-slim-trixie AS runtime-base

LABEL org.opencontainers.image.source="https://github.com/dexadata/dexaflow"
LABEL org.opencontainers.image.description="Dexaflow task base image (agent + Python runtime)"
LABEL org.opencontainers.image.licenses="Apache-2.0"

# Run as a NUMERIC non-root UID (not a login name). A PodSecurity `restricted`
# namespace enforces runAsNonRoot by verifying the image's user is non-root, and
# the kubelet can only verify a numeric UID: a NAME like `leoflow` is
# unresolvable, so the container is rejected even though the user is not root.
# 65532 is the de-facto "nonroot" UID from Google's distroless images, matching
# the UID the Helm chart pins for the control-plane and migration pods. The home
# dir is created and owned by this UID so runtime writes to it (e.g. __pycache__)
# succeed; the staging PVC is made group-writable at the pod level via fsGroup.
#
# The trailing chmod pins the home-dir mode instead of inheriting it from
# /etc/login.defs. Debian's `passwd` went 1:4.13 (bookworm) → 1:4.17.4 (trixie)
# and the HOME_MODE default tightened with it: the identical `useradd` line
# produced 0755 on bookworm and produces 0700 on trixie. Nothing supported
# breaks at 0700: a task pod runs as this very UID (buildSecurityContext sets
# runAsNonRoot with no runAsUser, so the kubelet uses the image's 65532) and the
# owner traverses its own home regardless, so the tighter mode is kept. What is
# not kept is the silence: a filesystem permission that moves because a distro
# default moved is the kind of drift that surfaces as an unexplained EACCES
# three releases later, so it is now stated here and independent of the suite.
# The system trust store (/etc/ssl/certs) is upgraded here, not left to the
# base image. Debian removed emSign ECC Root CA - G3, whose intermediates were
# compromised, in ca-certificates 20250419+deb13u1 (DSA-6572-1, #2067), but a
# slim base image keeps the ca-certificates it was built with, and a Python
# line past its end of life (3.10 from October 2026) is not rebuilt: the
# v0.5.5-rc.2 py3.10 image still carried 20250419. ssl, urllib and pip's
# truststore read this store; the certifi pins below cover requests and httpx.
# tests/test_runtime_image_trust_store.py in runtime/python fails without it.
# DL3008 (pin apt versions) is ignored on purpose: the point of the step is the
# newest ca-certificates of the base's Debian release, and a pinned version
# would freeze the store this step exists to refresh.
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends --only-upgrade ca-certificates \
 && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 65532 leoflow \
 && useradd --create-home --home-dir /home/leoflow --uid 65532 --gid 65532 leoflow \
 && chmod 0700 /home/leoflow

COPY --from=agent-build /out/dexaflow-agent /usr/local/bin/dexaflow-agent
# Pre-rename name, kept as a link: control planes and DAG images from before the
# rename launch the agent as `leoflow-agent`, and executor.agent_path defaults to it.
RUN ln -s dexaflow-agent /usr/local/bin/leoflow-agent
COPY --from=engine /usr/local/bin/dexaflow-engine /usr/local/bin/dexaflow-engine
COPY runtime/python /opt/leoflow-runtime

# pip is pinned to one release on every Python line (#1299). The slim base images
# ship whatever pip the line was released with (23.0.1 on 3.10, 24.0 on 3.11,
# 25.0.1 on 3.12, 26.2.1 on 3.13), and the older three carry fixable findings
# in pip itself (six or seven per line, CVE-2025-8869 among them, the newest
# fixed in 26.2.0). A DAG image
# runs this pip for its `requirements:` (internal/cli/compile_build.go), so the
# version is user-visible: pinning it here gives every line the same resolver
# instead of four. It is upgraded first so every later install runs on it.
#
# 26.2.2 is the floor, not just the newest release: it is the first pip that
# vendors certifi 2026.10.19, which drops emSign ECC Root CA - G3
# (GHSA-6q48-6c7w-9gw2, #2067); 26.2.1 vendors certifi 2026.6.17, which still
# holds it. pip verifies its downloads (a DAG image installing its
# `requirements:`) against that vendored bundle AND the system store through
# truststore, so this pin removes the certifi half only; /etc/ssl/certs is
# the ca-certificates upgrade above.
# tests/test_runtime_image_trust_store.py in runtime/python fails below it.
#
# pip 26 also ships a CycloneDX SBOM of the packages it vendors
# (pip/_vendor/bom.cdx.json), which Trivy reads. 26.3.1 is the first release
# whose vendored urllib3 (2.8.0) and msgpack (1.2.4) carry no fixable finding;
# 26.2.2 vendored urllib3 2.7.0 and msgpack 1.1.2. Its vendored setuptools
# 70.3.0 (pkg_resources only) still shows up, and no pip release vendors a fixed
# one yet, so it is accepted, by purl, in .trivyignore.yaml with the reasoning;
# bump this pin when one does.
ARG PIP_VERSION=26.3.1
RUN pip install --no-cache-dir "pip==${PIP_VERSION}"
RUN pip install --no-cache-dir /opt/leoflow-runtime

# Dexaflow DAGs are authored with the Apache Airflow Task SDK (`from airflow.sdk
# import DAG, task`), so the task container must be able to import it to load the
# user's dag.py. This is the lightweight Task SDK, not airflow-core, pinned to
# the 3.3.x line Dexaflow targets (ADR 0003 / parser SDK version).
ARG AIRFLOW_TASK_SDK_VERSION=1.3.1
RUN pip install --no-cache-dir "apache-airflow-task-sdk==${AIRFLOW_TASK_SDK_VERSION}"

# certifi is the CA bundle `requests` and `httpx` verify a task's HTTPS calls
# against, in place of the system trust store (other clients, such as urllib or
# OpenSSL defaults, read /etc/ssl/certs and are not covered by this pin). It
# comes in transitively with the Task SDK, so unpinned it is whatever release
# was newest when this layer was built: 2026.7.22 in the published images,
# which still trusts emSign ECC Root CA - G3, whose intermediates were
# compromised (GHSA-6q48-6c7w-9gw2, #2067).
# 2026.10.19 is the first release without it. Installed after the Task SDK so
# the pin is the version left in the image, and exact like the pins above so a
# rebuild does not move it; tests/test_runtime_image_trust_store.py in
# runtime/python fails when it falls below that release or moves before the
# Task SDK install. A DAG's own `requirements:` can still move certifi, as they
# can move any package of this image.
ARG CERTIFI_VERSION=2026.10.19
RUN pip install --no-cache-dir "certifi==${CERTIFI_VERSION}"

# tenacity also comes in transitively with the Task SDK (>=8.3.0), so unpinned
# it is whatever release was newest when this layer was built. A DAG image
# built without a daemon (ADR 0078) resolves its `requirements:` with every
# package of this image pinned, and google-genai, which the current
# apache-airflow-providers-google needs, caps tenacity under 9.2.0: with
# 9.2.1 here, that build fell back to apache-airflow-providers-google 6.0.0,
# a release for Airflow 2 that fails to import. 9.1.4 is the newest release
# under that cap and the one runtime/data/requirements.txt locks. The build
# also detects a package held back this way and keeps the whole build
# (internal/cli/wheels.go), so this pin only keeps the common connector on
# the faster path. Raise it when google-genai allows a newer tenacity.
ARG TENACITY_VERSION=9.1.4
RUN pip install --no-cache-dir "tenacity==${TENACITY_VERSION}"

# setuptools is upgraded ONLY where the base image already ships it. The
# python:3.10 and 3.11 slim images preinstall setuptools 79.0.1, whose vendored
# jaraco.context 5.3.0 (CVE-2026-23949) and wheel 0.45.1 (CVE-2026-24049) are
# fixable HIGH findings in the daily image scan (#1299). 80.10.2 is the first
# release vendoring the fixed versions of both (jaraco.context 6.1.0, wheel
# 0.46.3), and it stays on the 80.x line on purpose: setuptools 82 removed
# pkg_resources, which user DAG code on these lines may still import. One
# visible change comes with it: 79.0.1 warns about importing pkg_resources with a
# DeprecationWarning, hidden by default when a library does the import, while
# 80.10.2 raises a UserWarning, which is shown by default. A task whose
# dependencies import pkg_resources gains that warning line in its log, and a
# filter that turns UserWarning into an error now trips on it. The 3.12
# and 3.13 images ship no setuptools at all, and installing it there would add
# a package (and its findings) that the image does not have today, hence the
# guard rather than an unconditional install. Run after the Task SDK install so
# no later resolver step can move it back.
ARG SETUPTOOLS_VERSION=80.10.2
RUN if pip show --quiet setuptools >/dev/null 2>&1; then \
      pip install --no-cache-dir "setuptools==${SETUPTOOLS_VERSION}"; \
    fi

# dbt defaults its writable artifacts (target/, logs/, profiles.yml) to the project
# directory, but a compiled DAG image COPYs the project read-only (root-owned), so
# dbt would explode writing there. Point them at an ephemeral, always-writable /tmp
# dir instead: keeps the project read-only (a stronger posture) and lets the chart
# run task pods with readOnlyRootFilesystem + a /tmp emptyDir. Harmless for non-dbt
# tasks (they never read these). See #852.
ENV DBT_PROFILES_DIR=/tmp/leoflow/dbt \
    DBT_TARGET_PATH=/tmp/leoflow/dbt/target \
    DBT_LOG_PATH=/tmp/leoflow/dbt/logs

USER 65532:65532
WORKDIR /home/leoflow

# The agent is PID 1; it fetches the task spec and runs the user code.
ENTRYPOINT ["dexaflow-agent"]

# ── Stage 4 (variant `data`): the base plus connectors and dbt ───────────────
# Every package comes from runtime/data/requirements.txt, compiled with hashes
# from requirements.in (runtime/data/README.md), so a rebuild installs the same
# files and pip refuses anything else. The lock repeats the base's own pins
# (Task SDK, certifi, tenacity), so nothing above moves; only setuptools moves, to a
# release without pkg_resources (runtime/data/README.md). The lock is complete
# and was resolved with runtime/data/overrides.txt, which lifts declared
# bounds on purpose, so pip installs it as is (--no-deps) instead of resolving
# again and refusing those bounds.
#
# mysqlclient (apache-airflow-providers-mysql) ships only as a source
# distribution: it builds against libmariadb here, in the same layer that then
# removes the compiler and headers, so only the shared library stays.
FROM runtime-base AS runtime-data
USER 0:0
COPY runtime/data/requirements.txt /opt/dexaflow-data/requirements.txt
# hadolint ignore=DL3008
RUN test "$(python -c 'import sys; print("%d.%d" % sys.version_info[:2])')" = 3.11 \
 && apt-get update \
 && apt-get install -y --no-install-recommends libmariadb3 \
 && apt-get install -y --no-install-recommends gcc libc6-dev pkg-config libmariadb-dev \
 && pip install --no-cache-dir --no-deps --require-hashes -r /opt/dexaflow-data/requirements.txt \
 && apt-get purge -y --auto-remove gcc libc6-dev pkg-config libmariadb-dev \
 && rm -rf /var/lib/apt/lists/*
# Fail the build, not a customer's task, when a promised import is missing.
RUN python -c "import airflow.providers.postgres, airflow.providers.mysql, airflow.providers.amazon, airflow.providers.databricks, airflow.providers.snowflake, airflow.providers.http, airflow.providers.google.cloud.hooks.bigquery, airflow.providers.common.sql, psycopg2, MySQLdb, boto3, google.cloud.bigquery, google.cloud.storage, databricks.sql, snowflake.connector, dbt.cli.main, dbt.adapters.postgres, dbt.adapters.snowflake, dbt.adapters.bigquery, dbt.adapters.bigquery.clients, dbt.adapters.databricks" \
 && dbt --version
USER 65532:65532

# The published image: the variant RUNTIME_VARIANT names.
# hadolint ignore=DL3006
FROM runtime-${RUNTIME_VARIANT}

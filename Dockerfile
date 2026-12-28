# syntax=docker/dockerfile:1.7
# Multi-arch (linux/amd64 + linux/arm64) production image for blood-clusters.
# Installs the pinned Blood v0.0.24 Linux toolchain (SHA-256 verified), runs `blood check` +
# `blood test` on Linux (epoll/eventfd/signalfd), compiles the native release binary, and
# copies only the binary into a minimal non-root Debian slim runtime image.

ARG BLOOD_VERSION=0.0.24

FROM ubuntu:24.04 AS builder
ARG BLOOD_VERSION
ARG TARGETARCH

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      clang \
      curl \
      git \
      libc6-dev \
      lld \
      xz-utils \
    && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    case "${TARGETARCH}" in \
      arm64) \
        BLOOD_ARCH="linux-arm64"; \
        BLOOD_SHA256="668b100fa33ad18a6ecd06977bf758c0c24eccdcdf2ea8f813d37d83c7f483d9"; \
        ;; \
      amd64) \
        BLOOD_ARCH="linux-x86_64"; \
        BLOOD_SHA256="e17a873659d8efbc8b772a50fdfda5d4caa34918f03d69b7bbc519028aceda94"; \
        ;; \
      *) \
        echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; \
        exit 1; \
        ;; \
    esac; \
    TARBALL="blood-${BLOOD_VERSION}-${BLOOD_ARCH}.tar.gz"; \
    URL="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}/${TARBALL}"; \
    curl -fsSL "${URL}" -o "/tmp/${TARBALL}"; \
    echo "${BLOOD_SHA256}  /tmp/${TARBALL}" | sha256sum -c -; \
    mkdir -p /opt/blood; \
    tar -xzf "/tmp/${TARBALL}" -C /opt/blood; \
    rm -f "/tmp/${TARBALL}"; \
    ln -s /opt/blood/blood /usr/local/bin/blood; \
    blood --version

WORKDIR /src
COPY package.blood package.lock ./
RUN blood pkg fetch

COPY *.blood ./
RUN blood check --all-errors \
    && blood test \
    && mkdir -p /out \
    && blood build blood_cluster.probe.main --release --opt 3 --lto thin -o /out/blood-probe-runner \
    && ls -lh /out/blood-probe-runner

FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin blood

COPY --from=builder /out/blood-probe-runner /usr/local/bin/blood-probe-runner

USER 10001:10001

ENV CLUSTER_RUNNER_PORT=8080 \
    CLUSTER_ADMIN_PORT=3000

EXPOSE 8080 3000

ENTRYPOINT ["/usr/local/bin/blood-probe-runner"]

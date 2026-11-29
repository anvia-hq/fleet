# syntax=docker/dockerfile:1.7
#
# fleet "starter" image: Ubuntu with the dev tools coding agents usually reach for.
# Built for linux/amd64 and linux/arm64 (Apple Silicon libkrun and Linux Firecracker).
# Docker-in-the-sandbox is intentionally not included; see images/starter/README.md.

ARG UBUNTU_VERSION=24.04
ARG NODE_MAJOR=22
ARG UV_IMAGE=ghcr.io/astral-sh/uv:latest

FROM ${UV_IMAGE} AS uv

FROM ubuntu:${UBUNTU_VERSION}

ARG NODE_MAJOR
ARG TARGETARCH

# fleet execs commands without the image's ENV (and with HOME=/), so nothing below may depend on
# an ENV value at run time. Build-time-only variables are fine; run-time config lives in files.
ENV DEBIAN_FRONTEND=noninteractive \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    BUN_INSTALL=/usr/local

# Core CLI tools, build chain, Python, PHP, and media tooling.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential ca-certificates composer curl ffmpeg git gnupg jq less \
      openssh-client php-cli php-curl php-mbstring php-xml php-zip pkg-config \
      procps python3 python3-pip python3-venv python-is-python3 ripgrep unzip xz-utils \
 && rm -rf /var/lib/apt/lists/*

# GitHub CLI from the official apt repository.
RUN install -d -m 0755 /etc/apt/keyrings \
 && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg \
      -o /etc/apt/keyrings/githubcli-archive-keyring.gpg \
 && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
 && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
      > /etc/apt/sources.list.d/github-cli.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends gh \
 && rm -rf /var/lib/apt/lists/*

# The sandbox is disposable, so `pip install` may modify the system Python (PEP 668).
RUN printf '[global]\nbreak-system-packages = true\ndisable-pip-version-check = true\n' > /etc/pip.conf

# Node.js (latest release of the chosen LTS line) from nodejs.org, checksum-verified.
# Ships npm; pnpm is installed as a real binary because corepack would download it on first use,
# and sandboxes have no network by default.
RUN set -eux; \
    case "${TARGETARCH}" in amd64) node_arch=x64 ;; arm64) node_arch=arm64 ;; *) echo "unsupported arch ${TARGETARCH}"; exit 1 ;; esac; \
    base="https://nodejs.org/dist/latest-v${NODE_MAJOR}.x"; \
    curl -fsSL "${base}/SHASUMS256.txt" -o /tmp/SHASUMS256.txt; \
    file="$(grep "linux-${node_arch}.tar.xz" /tmp/SHASUMS256.txt | awk '{print $2}')"; \
    curl -fsSL "${base}/${file}" -o "/tmp/${file}"; \
    (cd /tmp && grep " ${file}\$" SHASUMS256.txt | sha256sum -c -); \
    tar -xJf "/tmp/${file}" -C /usr/local --strip-components=1 --no-same-owner; \
    rm -f /tmp/SHASUMS256.txt "/tmp/${file}"; \
    npm install -g pnpm@latest; \
    rm -rf /root/.npm; \
    node --version; npm --version; pnpm --version

# Bun and uv.
RUN curl -fsSL https://bun.sh/install | bash \
 && bun --version
COPY --from=uv /uv /uvx /usr/local/bin/

# Playwright with its Chromium build (Google Chrome has no Linux arm64 build, so Chromium is the
# portable choice). `--with-deps` installs the system libraries it needs.
RUN npm install -g playwright@latest \
 && playwright install --with-deps chromium \
 && ln -s "$(find /ms-playwright -type f -name chrome -path '*chrome-linux*' | head -1)" /usr/local/bin/chromium \
 && mkdir -p /root/.cache /.cache \
 && ln -s /ms-playwright /root/.cache/ms-playwright \
 && ln -s /ms-playwright /.cache/ms-playwright \
 && rm -rf /var/lib/apt/lists/* /root/.npm /tmp/*

WORKDIR /root
CMD ["/bin/bash"]

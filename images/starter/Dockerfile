# syntax=docker/dockerfile:1.7
#
# fleet "starter" image: Ubuntu with the dev tools coding agents usually reach for.
# Built for linux/amd64 and linux/arm64 (Apple Silicon libkrun and Linux Firecracker).
# Docker-in-the-sandbox is intentionally not included; see images/starter/README.md.

# Tool versions are pinned to what was tested on a real fleet VM. To update, change the value here,
# rebuild, and re-run the checks in images/starter/README.md. `gh`, ffmpeg, PHP and the rest come
# from their apt repositories and follow the Ubuntu / GitHub CLI releases at build time.
ARG UBUNTU_VERSION=24.04
ARG NODE_VERSION=22.23.5
ARG PNPM_VERSION=12.23.0
ARG BUN_VERSION=1.4.5
ARG UV_VERSION=0.13.10
ARG PLAYWRIGHT_VERSION=1.65.1

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

FROM ubuntu:${UBUNTU_VERSION}

ARG NODE_VERSION
ARG PNPM_VERSION
ARG BUN_VERSION
ARG PLAYWRIGHT_VERSION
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

# Node.js from nodejs.org, checked against the release's SHASUMS256.txt (guards against corruption;
# it is served from the same origin as the tarball, so it is not a defense against a compromised origin).
# Ships npm; pnpm is installed as a real binary because corepack would download it on first use,
# and sandboxes have no network by default.
RUN set -eux; \
    case "${TARGETARCH}" in amd64) node_arch=x64 ;; arm64) node_arch=arm64 ;; *) echo "unsupported arch ${TARGETARCH}"; exit 1 ;; esac; \
    base="https://nodejs.org/dist/v${NODE_VERSION}"; \
    file="node-v${NODE_VERSION}-linux-${node_arch}.tar.xz"; \
    curl -fsSL "${base}/SHASUMS256.txt" -o /tmp/SHASUMS256.txt; \
    curl -fsSL "${base}/${file}" -o "/tmp/${file}"; \
    (cd /tmp && grep " ${file}\$" SHASUMS256.txt | sha256sum -c -); \
    tar -xJf "/tmp/${file}" -C /usr/local --strip-components=1 --no-same-owner; \
    rm -f /tmp/SHASUMS256.txt "/tmp/${file}"; \
    npm install -g "pnpm@${PNPM_VERSION}"; \
    rm -rf /root/.npm; \
    node --version; npm --version; pnpm --version

# Bun and uv.
RUN curl -fsSL https://bun.sh/install | bash -s "bun-v${BUN_VERSION}" \
 && bun --version
COPY --from=uv /uv /uvx /usr/local/bin/

# Playwright with its Chromium build (Google Chrome has no Linux arm64 build, so Chromium is the
# portable choice). `--with-deps` installs the system libraries it needs.
RUN npm install -g "playwright@${PLAYWRIGHT_VERSION}" \
 && playwright install --with-deps chromium \
 && chrome="$(find /ms-playwright -type f -name chrome -path '*chrome-linux*' | sort | head -1)" \
 && test -x "${chrome}" \
 && ln -s "${chrome}" /usr/local/bin/chromium \
 && chromium --version \
 && mkdir -p /root/.cache /.cache \
 && ln -s /ms-playwright /root/.cache/ms-playwright \
 && ln -s /ms-playwright /.cache/ms-playwright \
 && rm -rf /var/lib/apt/lists/* /root/.npm /tmp/*

WORKDIR /root
CMD ["/bin/bash"]

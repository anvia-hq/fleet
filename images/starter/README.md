# fleet starter image

A ready-to-use Ubuntu 24.04 image with the tools coding agents usually need, so a fresh sandbox can
run real work without installing anything first.

```sh
fleet image pull ghcr.io/anvia-hq/fleet-starter:latest
fleet create --id dev --image ghcr.io/anvia-hq/fleet-starter:latest --cpu 2 --mem 2048
fleet exec dev -- node --version
```

Use at least `--mem 2048` if you run the browser. The image is roughly 3 GB uncompressed (under 1 GB to download), so the first pull takes a while;
later creates reuse the cached image and start quickly.

## What is inside

| Area | Tools |
| --- | --- |
| Source control | `git`, `gh` (GitHub CLI), `openssh-client` |
| JavaScript | Node.js 22, `npm`, `pnpm`, `bun` |
| Python | `python3` (also `python`), `pip`, `uv`, `venv` |
| PHP | `php-cli`, `composer` |
| Search and data | `rg` (ripgrep), `jq`, `curl`, `unzip` |
| Media and browser | `ffmpeg`, `playwright`, Chromium (`chromium`, also under `/ms-playwright`) |
| Build chain | `build-essential`, `pkg-config` |

Not included: Docker and docker-compose. Running a container daemon inside the sandbox needs
kernel features and an init system that fleet guests do not provide yet; it will be revisited
separately.

## Notes for running it in a sandbox

- **Chromium needs `--no-sandbox`.** Playwright: `chromium.launch({ args: ["--no-sandbox"] })`.
  The microVM is the isolation boundary. Google Chrome has no Linux arm64 build, so Playwright's
  Chromium is used on both architectures.
- **Egress is off by default.** `gh`, `pip install`, `npm install`, and browsing need an allowlist,
  for example `--allow-host registry.npmjs.org --allow-host pypi.org --allow-host files.pythonhosted.org`.
  Pass tokens as `--secret` bindings so they never enter the guest.
- **`pip install` works globally** (PEP 668 protection is turned off in `/etc/pip.conf`); the
  sandbox is disposable. Use `uv` or `python -m venv` if you prefer isolation.
- **Image `ENV` is not applied by fleet today.** Commands run with fleet's own environment (for
  example `HOME=/`), so this image never relies on `ENV` at run time. Playwright's browser cache is
  symlinked into both `/.cache` and `/root/.cache`, and pip is configured through `/etc/pip.conf`.

## Building locally

```sh
docker build -t fleet-starter:local images/starter
```

CI (`.github/workflows/starter-image.yml`) builds `linux/amd64` and `linux/arm64` on native runners.
Pull requests build and smoke-test only; pushes to `main` publish `latest` and `sha-<commit>` to
GHCR.

Node, pnpm, bun, uv, and Playwright are pinned by `ARG` at the top of the Dockerfile to the versions
that were tested in a real fleet VM; bump them deliberately and re-test. `gh`, ffmpeg, PHP, and
Composer come from their apt repositories and follow Ubuntu and GitHub CLI releases at build time.

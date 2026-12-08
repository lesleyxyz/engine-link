# syntax=docker/dockerfile:1
#
# SC Live 4 Discovery Hub: the Python core and hub-edge (Go) in one image.
#
# hub-edge uses the enginedj-eaas library through a replace directive in edge/go.mod
# (replace enginedj-eaas => ../../rea-enginedj-eaas). The build therefore needs that
# repository as a named build context called "enginedj" (compose.yaml passes it as
# build.additional_contexts):
#
#   docker build --build-context enginedj=../rea-enginedj-eaas -t engine-link-hub .
#
# Optional beatportdl (see BEATPORTDL_VERSION below):
#
#   docker build --build-context enginedj=../rea-enginedj-eaas \
#     --build-arg BEATPORTDL_VERSION=1.0.7 -t engine-link-hub .
#
# Another platform, e.g. a Raspberry Pi 4/5 image built on a PC (the Go stage
# cross-compiles; the Python stage runs under QEMU, so install binfmt support first):
#
#   docker buildx build --platform linux/arm64 --build-context enginedj=../rea-enginedj-eaas \
#     -t engine-link-hub:arm64 --load .

# -- enginedj: placeholder for the named build context --------------------------------
# --build-context enginedj=... replaces this stage. Without it the build stops here.
FROM --platform=$BUILDPLATFORM golang:1.26 AS enginedj
RUN echo "hub-edge needs the enginedj-eaas sources. Build with:" >&2 \
 && echo "  docker build --build-context enginedj=../rea-enginedj-eaas ." >&2 \
 && exit 1

# -- edge: hub-edge as a static binary for the target platform ------------------------
FROM --platform=$BUILDPLATFORM golang:1.26 AS edge
ARG TARGETOS
ARG TARGETARCH
# The layout the replace directive expects: the hub at /src/engine-link, enginedj-eaas
# next to it at /src/rea-enginedj-eaas. Bind mounts keep both out of the image layers.
WORKDIR /src/engine-link/edge
RUN --mount=type=bind,source=edge,target=/src/engine-link/edge \
    --mount=type=bind,from=enginedj,target=/src/rea-enginedj-eaas \
    --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/hub-edge ./cmd/hub-edge

# -- node: the JavaScript runtime for yt-dlp's YouTube challenge solver ---------------
# yt-dlp accepts Node.js 22 or newer. Debian trixie, the runtime's base, packages
# Node.js 20, so the binary (only the binary, not npm) comes from the official image of
# the current LTS line built on the same Debian release.
FROM node:24-trixie-slim AS node

# -- runtime -------------------------------------------------------------------------
FROM python:3.12-slim-trixie AS runtime

ARG TARGETARCH
# A beatportdl release to install, e.g. 1.0.7 (github.com/unspok3n/beatportdl). Empty:
# not installed. beatportdl downloads with YOUR OWN Beatport account and needs an active
# Beatport streaming plan; the hub only runs it for tracks you load (docs/beatportdl.md).
ARG BEATPORTDL_VERSION=""
# Optional SHA-256 of that release asset, checked when set (one platform per build).
ARG BEATPORTDL_SHA256=""
# The user the hub runs as. Match the owner of a bind-mounted data directory.
ARG HUB_UID=1000
ARG HUB_GID=1000

# HUB_CONFIG lets `docker compose exec hub hub secrets ...` find the config (and with it
# the data directory). HUB_SECRETS_KEYRING=0: a container has no OS keyring, so secrets
# not given in the environment live in /data/secrets.json.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PATH="/app/.venv/bin:$PATH" \
    HUB_CONFIG=/config/config.toml \
    HUB_SECRETS_KEYRING=0

# ffmpeg: yt-dlp transcodes with it when YouTube has no AAC/M4A stream, and beatportdl's
# medium-hls quality needs it. curl: the health check and the beatportdl download.
# tini: PID 1, which reaps the processes the hub starts and forwards SIGTERM to it.
# libatomic1: the official Node.js binary links it on some architectures (arm).
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl ffmpeg libatomic1 tini \
 && rm -rf /var/lib/apt/lists/*

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=ghcr.io/astral-sh/uv:0.11.11 /uv /uvx /usr/local/bin/

RUN if [ -n "$BEATPORTDL_VERSION" ]; then \
      case "$TARGETARCH" in \
        amd64|arm64) ;; \
        *) echo "beatportdl has no linux-$TARGETARCH release" >&2; exit 1 ;; \
      esac; \
      curl -fsSL --retry 3 -o /usr/local/bin/beatportdl \
        "https://github.com/unspok3n/beatportdl/releases/download/v${BEATPORTDL_VERSION#v}/beatportdl-linux-${TARGETARCH}" \
      && if [ -n "$BEATPORTDL_SHA256" ]; then \
           echo "$BEATPORTDL_SHA256  /usr/local/bin/beatportdl" | sha256sum -c -; \
         fi \
      && chmod 0755 /usr/local/bin/beatportdl; \
    fi

WORKDIR /app
# Dependencies first, so a change to the hub's code does not reinstall them.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --no-dev --no-install-project
COPY pyproject.toml uv.lock README.md ./
COPY hub ./hub
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable

# The [edge] section's automatic lookup finds hub-edge on PATH.
COPY --from=edge /out/hub-edge /usr/local/bin/hub-edge

RUN groupadd --gid "$HUB_GID" hub \
 && useradd --uid "$HUB_UID" --gid hub --create-home --home-dir /home/hub \
      --shell /usr/sbin/nologin hub \
 && mkdir -p /config /data /music \
 && chown hub:hub /data

USER hub
# Relative Local and Spotify paths resolve against the working directory. A relative
# [server] data_dir resolves against /config, which is read-only: set data_dir = "/data".
WORKDIR /data
# /config: config.toml (read-only). /data: the database, the audio cache and
# secrets.json (the container has no OS keyring). /music: Local provider roots.
VOLUME ["/config", "/data", "/music"]

# Engine's fixed ports: UDP 11224 discovery, TCP 50010 gRPC, TCP 50020 HTTP. With
# network_mode: host (compose.yaml) the hub uses them on the host directly.
EXPOSE 11224/udp 50010/tcp 50020/tcp

# Players request /ping on the HTTP port first; hub-edge answers it once it serves. With
# [server] bind_ip set, 127.0.0.1 is not served: set HUB_HEALTHCHECK_URL to
# http://<bind_ip>:50020/ping.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD curl -fsS --max-time 4 -o /dev/null "${HUB_HEALTHCHECK_URL:-http://127.0.0.1:50020/ping}" || exit 1

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["hub", "run", "--config", "/config/config.toml"]

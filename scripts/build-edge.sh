#!/usr/bin/env bash
# Build hub-edge, the Engine-facing Go half of the hub (edge/README.md).
#
#   scripts/build-edge.sh [--os GOOS] [--arch GOARCH] [--out PATH] [--test]
#
#   (no options)    build for this machine into edge/hub-edge (edge/hub-edge.exe on
#                   Windows), where `hub run` finds it by itself
#   --os, --arch    cross-compile. The binary is then edge/hub-edge-<os>-<arch>[.exe];
#                   copy it to the target machine as <repo>/bin/hub-edge (hub-edge.exe on
#                   Windows), or set [edge] binary in its config.toml
#   --out PATH      write the binary to PATH instead
#   --test          run go vet and go test (for this machine) before building
#
# Cross-compiles (pure Go with CGO_ENABLED=0: static binaries, no C toolchain needed):
#
#   scripts/build-edge.sh --os linux --arch arm64      # Raspberry Pi 4/5, 64-bit OS
#   scripts/build-edge.sh --os linux --arch amd64      # x86-64 Linux: mini PC, NAS
#   scripts/build-edge.sh --os windows --arch amd64    # Windows on x86-64
#
# The edge needs Go 1.26 (an older go, 1.21 or newer, downloads that toolchain by itself
# with the default GOTOOLCHAIN=auto). edge/go.mod takes enginedj-eaas from
# github.com/lesleyxyz/enginedj-eaas (go downloads it); point its replace directive at a
# local checkout (e.g. ../../rea-enginedj-eaas) to build against that instead.
set -euo pipefail

TARGET_OS=""
TARGET_ARCH=""
OUT=""
RUN_TESTS=0

# The comment block above, without the shebang and the "# " prefixes.
usage() { awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"; }
die() { echo "error: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --os) [ $# -ge 2 ] || die "--os needs a value"; TARGET_OS="$2"; shift 2 ;;
    --arch) [ $# -ge 2 ] || die "--arch needs a value"; TARGET_ARCH="$2"; shift 2 ;;
    --out) [ $# -ge 2 ] || die "--out needs a value"; OUT="$2"; shift 2 ;;
    --test) RUN_TESTS=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

command -v go >/dev/null 2>&1 || die "go is not on PATH (install Go 1.26 from https://go.dev/dl/)"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EDGE_DIR="$REPO_ROOT/edge"
[ -f "$EDGE_DIR/go.mod" ] || die "$EDGE_DIR/go.mod not found"

# When the replace directive points at a local checkout, a missing one is the most likely
# failure: say so before go does. A module path (github.com/...) is downloaded by go.
REPLACE_PATH="$(sed -n 's/^replace[[:space:]]\{1,\}enginedj-eaas[[:space:]]\{1,\}=>[[:space:]]\{1,\}\([^[:space:]]\{1,\}\).*$/\1/p' "$EDGE_DIR/go.mod" | head -n 1)"
case "$REPLACE_PATH" in
  .*|/*|[A-Za-z]:*) ;;
  *) REPLACE_PATH="" ;;
esac
if [ -n "$REPLACE_PATH" ]; then
  case "$REPLACE_PATH" in
    /*|[A-Za-z]:*) LIB_DIR="$REPLACE_PATH" ;;
    *) LIB_DIR="$EDGE_DIR/$REPLACE_PATH" ;;
  esac
  if [ -d "$(dirname "$LIB_DIR")" ]; then
    LIB_DIR="$(cd "$(dirname "$LIB_DIR")" && pwd)/$(basename "$LIB_DIR")"
  fi
  if [ ! -f "$LIB_DIR/go.mod" ]; then
    die "enginedj-eaas not found at $LIB_DIR (edge/go.mod: replace enginedj-eaas => $REPLACE_PATH); check it out next to this repository"
  fi
fi

HOST_OS="$(cd "$EDGE_DIR" && go env GOHOSTOS)"
HOST_ARCH="$(cd "$EDGE_DIR" && go env GOHOSTARCH)"
GOOS_OUT="${TARGET_OS:-$HOST_OS}"
GOARCH_OUT="${TARGET_ARCH:-$HOST_ARCH}"
EXE=""
if [ "$GOOS_OUT" = "windows" ]; then
  EXE=".exe"
fi
CROSS=0
if [ "$GOOS_OUT" != "$HOST_OS" ] || [ "$GOARCH_OUT" != "$HOST_ARCH" ]; then
  CROSS=1
fi

if [ -z "$OUT" ]; then
  if [ "$CROSS" -eq 1 ]; then
    OUT="$EDGE_DIR/hub-edge-$GOOS_OUT-$GOARCH_OUT$EXE"
  else
    OUT="$EDGE_DIR/hub-edge$EXE"
  fi
else
  # go build runs inside edge/, so a relative --out is made absolute first.
  case "$OUT" in
    /*|[A-Za-z]:*) ;;
    *) OUT="$PWD/$OUT" ;;
  esac
fi
mkdir -p "$(dirname "$OUT")"

cd "$EDGE_DIR"
echo "$(go version) -> $GOOS_OUT/$GOARCH_OUT"

if [ "$RUN_TESTS" -eq 1 ]; then
  echo "go vet ./..."
  go vet ./...
  # The tests listen on 127.0.0.1 on ports the system picks and send no discovery
  # broadcasts, so they are safe next to a running hub or EAAS host.
  echo "go test ./..."
  go test ./...
fi

CGO_ENABLED=0 GOOS="$GOOS_OUT" GOARCH="$GOARCH_OUT" \
  go build -trimpath -ldflags="-s -w" -o "$OUT" ./cmd/hub-edge

echo "built $OUT"
if [ "$CROSS" -eq 1 ]; then
  echo "copy it to the $GOOS_OUT/$GOARCH_OUT machine as <repo>/bin/hub-edge$EXE, or set [edge] binary there"
fi

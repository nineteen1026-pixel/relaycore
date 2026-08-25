#!/usr/bin/env bash
set -euo pipefail

IMAGE="${1:?usage: ./build_benzhi_docker.sh <image> <linux/arm64|linux/amd64>}"
PLATFORM="${2:?usage: ./build_benzhi_docker.sh <image> <linux/arm64|linux/amd64>}"

case "$PLATFORM" in
  linux/arm64|linux/amd64) ;;
  *) echo "unsupported platform: $PLATFORM" >&2; exit 1 ;;
esac

TAG="${PLATFORM##*/}"
grep -qE '^go 1\.22$' go.mod
if grep -q '^toolchain ' go.mod; then
  echo "go.mod must not contain a toolchain directive" >&2
  exit 1
fi

docker buildx build --platform "$PLATFORM" --load \
  -t "$IMAGE:$TAG" -f benzhi.Dockerfile .

docker run --rm --pull=never --platform "$PLATFORM" "$IMAGE:$TAG" \
  bash -c 'GOPROXY=off go version && GOPROXY=off go build ./... && GOPROXY=off go test ./... && echo CONTAINER_OK'

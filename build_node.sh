#!/bin/bash
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
arch="${1:-amd64}"
case "$arch" in amd64|arm64) ;; *) echo "用法: bash build_node.sh [amd64|arm64]" >&2; exit 1 ;; esac
mkdir -p "$SCRIPT_DIR/artifacts"
build() {
  local dir=$1 file=$2 pkg=$3
  if command -v go >/dev/null 2>&1; then
    (cd "$SCRIPT_DIR/go-gost$dir" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -mod=readonly -trimpath -ldflags="-s -w" -o "$SCRIPT_DIR/artifacts/$file" "$pkg")
  else
    command -v docker >/dev/null || { echo "请安装 Go 1.23.4+ 或 Docker 后编译节点" >&2; return 1; }
    docker run --rm -e CGO_ENABLED=0 -e GOOS=linux -e GOARCH="$arch" \
      -v "$SCRIPT_DIR/go-gost:/src:ro" -v "$SCRIPT_DIR/shared:/shared:ro" -v "$SCRIPT_DIR/artifacts:/out" -w "/src$dir" \
      golang:1.23.4 go build -mod=readonly -trimpath -ldflags="-s -w" -o "/out/$file" "$pkg"
  fi
}
build '' "gost-linux-$arch" .
build /x "flux-migrate-linux-$arch" ./cmd/flux-migrate
echo "节点和迁入工具已生成于 $SCRIPT_DIR/artifacts (linux/$arch)"

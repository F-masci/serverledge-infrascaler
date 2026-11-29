#!/usr/bin/env bash
set -euo pipefail

# Generates Go gRPC/Protobuf stubs from proto/infrascaler/v1/scaling.proto.
# Requires protoc, protoc-gen-go, and protoc-gen-go-grpc in PATH.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"

PROTO_DIR="$REPO_ROOT/proto"
PROTO_FILE="$PROTO_DIR/infrascaler/v1/scaling.proto"
GO_OUT_DIR="$REPO_ROOT/internal/proto/infrascaler/v1"

for bin in protoc protoc-gen-go protoc-gen-go-grpc; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "Error: $bin not found in PATH" >&2
    exit 1
  fi
done

mkdir -p "$GO_OUT_DIR"

echo "Generating Go stubs with $(protoc --version) -> $GO_OUT_DIR"
protoc \
  -I "$PROTO_DIR" \
  --go_out="$GO_OUT_DIR" \
  --go_opt=paths=source_relative \
  --go-grpc_out="$GO_OUT_DIR" \
  --go-grpc_opt=paths=source_relative \
  "$PROTO_FILE"

# Flatten nested source_relative path if protoc placed files under infrascaler/v1/.
if [[ -d "$GO_OUT_DIR/infrascaler/v1" ]]; then
  mv "$GO_OUT_DIR/infrascaler/v1/"*.go "$GO_OUT_DIR/"
  rm -rf "$GO_OUT_DIR/infrascaler"
fi

echo "Done."

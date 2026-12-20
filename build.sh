#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

echo "==> Building mcp_client_wasm (wasm32-unknown-unknown --release)..."
cargo build \
  --manifest-path "$ROOT_DIR/Cargo.toml" \
  -p mcp_client_wasm \
  --target wasm32-unknown-unknown \
  --release

cp "$ROOT_DIR/target/wasm32-unknown-unknown/release/mcp_client_wasm.wasm" \
   "$ROOT_DIR/mcp_client.wasm"

echo "==> Building azo-mcp-driver (--release)..."
cargo build \
  --manifest-path "$ROOT_DIR/Cargo.toml" \
  -p azo-mcp-driver \
  --release

mkdir -p "$ROOT_DIR/bin"
cp "$ROOT_DIR/target/release/azo-mcp-driver" \
   "$ROOT_DIR/bin/azo-mcp-driver"
chmod +x "$ROOT_DIR/bin/azo-mcp-driver"

echo "==> Built artifacts:"
ls -lh "$ROOT_DIR/mcp_client.wasm" "$ROOT_DIR/bin/azo-mcp-driver"

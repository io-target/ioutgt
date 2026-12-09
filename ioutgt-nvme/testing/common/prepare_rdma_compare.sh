#!/bin/bash
# Host-side preparation for ioutgt-nvme/testing/vmtest/ioutgt_rdma_compare.sh: build
# the release RDMA target it launches. The guest finds it by path
# (target/release/ioutgt-nvme), so nothing needs publishing.
set -eu
TOP="$(cd "$(dirname "$0")/../../.." && pwd)"   # workspace root: Cargo.toml, target/
cd "$TOP"
cargo build --release -p ioutgt-nvme
[ -x "$TOP/target/release/ioutgt-nvme" ] || {
    echo "FAIL: release ioutgt-nvme not built" >&2
    exit 1
}
echo "built target/release/ioutgt-nvme"

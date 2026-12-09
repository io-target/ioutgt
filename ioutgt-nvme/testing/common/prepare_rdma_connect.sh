#!/bin/bash
# Host-side preparation for ioutgt-nvme/testing/vmtest/ioutgt_rdma_connect.sh: build
# the target binary the guest launches. The guest finds it by path
# (target/debug/ioutgt-nvme, relative to the tree the test locates),
# so nothing needs publishing -- it just has to exist.
set -eu
TOP="$(cd "$(dirname "$0")/../../.." && pwd)"   # workspace root: Cargo.toml, target/
cd "$TOP"
cargo build -p ioutgt-nvme
[ -x "$TOP/target/debug/ioutgt-nvme" ] || {
    echo "FAIL: ioutgt-nvme binary not built" >&2
    exit 1
}
echo "built target/debug/ioutgt-nvme"

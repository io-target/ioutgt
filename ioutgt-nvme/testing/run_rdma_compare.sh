#!/bin/bash
# Build the ioutgt-nvme (rdma) target (release) on the host, then run the
# NVMe/RDMA A/B comparison inside the vmtest guest: ioutgt-nvme (rdma) vs the
# in-kernel nvmet-rdma target, both driven through ioutgt-nvme/testing/local_tgt.sh with
# TRANSPORT=rdma over soft-RoCE, gated by a crc32c fio --verify on each.
#
# The guest sees the repo read-only over 9p and runs the entrypoint by path
# (it calls ./ioutgt-nvme/testing/local_tgt.sh), so — unlike
# run_rdma_connect.sh — there is
# nothing to copy into the vmtest tests dir; we just point vmtest at the script.
set -euo pipefail

TESTING="$(cd "$(dirname "$0")" && pwd)"   # this package's testing dir
TOP="$(cd "$TESTING/../.." && pwd)"         # workspace root: Cargo.toml, target/
cd "$TOP"
. "$TESTING/common/vmtest.sh"     # RUN_VM + VMTEST_DATA_DIR + VM config

cargo build --release -p ioutgt-nvme
[ -x "$TOP/target/release/ioutgt-nvme" ] || { echo "FAIL: ioutgt-nvme (rdma) release binary not built"; exit 1; }

exec "$RUN_VM" "$TESTING/vmtest/ioutgt_rdma_compare.sh"

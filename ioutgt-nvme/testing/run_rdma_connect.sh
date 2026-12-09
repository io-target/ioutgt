#!/bin/bash
# Build the ioutgt-nvme (rdma) target binary on the host and run a real
# `nvme connect -t rdma` bring-up inside the vmtest guest (which provides a
# soft-RoCE rdma_rxe device and the in-kernel nvme-rdma host). The guest
# entrypoint (ioutgt-nvme/testing/vmtest/ioutgt_rdma_connect.sh) loads the
# modules, adds an rxe device on the guest NIC, starts the target, and drives
# discover/connect/identify/read/disconnect.
set -euo pipefail

TESTING="$(cd "$(dirname "$0")" && pwd)"   # this package's testing dir
TOP="$(cd "$TESTING/../.." && pwd)"         # workspace root: Cargo.toml, target/
cd "$TOP"
. "$TESTING/common/vmtest.sh"     # RUN_VM + VMTEST_DATA_DIR + VM config

cargo build -p ioutgt-nvme
BIN="$TOP/target/debug/ioutgt-nvme"
[ -x "$BIN" ] || { echo "FAIL: ioutgt-nvme binary not built"; exit 1; }

# Run the in-tree script by path: no copy into the vmtest checkout, and
# the guest keeps $0 inside this repo so the script finds the tree (and
# the binary) itself instead of taking them as arguments.
exec "$RUN_VM" "$TESTING/vmtest/ioutgt_rdma_connect.sh"

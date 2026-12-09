#!/bin/bash
# Build the ioutgt (neutral verbs/CM layer) and ioutgt-nvme (NVMe/RDMA) lib
# test binaries on the host and run their rxe_ loopback functional tests
# inside the vmtest guest, which provides a soft-RoCE (rdma_rxe) device. The
# guest entrypoint (ioutgt-nvme/testing/vmtest/ioutgt_rdma_loopback.sh) loads rdma_rxe,
# adds an rxe device on the guest NIC, and runs the prebuilt test binaries.
set -euo pipefail

TESTING="$(cd "$(dirname "$0")" && pwd)"   # this package's testing dir
TOP="$(cd "$TESTING/../.." && pwd)"         # workspace root: Cargo.toml, target/
cd "$TOP"
. "$TESTING/common/vmtest.sh"     # RUN_VM + VMTEST_DATA_DIR + VM config

# Take the LIB test harness paths from cargo itself: the deps/ glob is ambiguous
# (the package's clap bin also lands there as ioutgt_nvme-<hash>, and
# picking it by mtime hands the guest a binary that rejects --test-threads).
# Selecting the harnesses and publishing them is shared with run_vmtest.sh,
# which runs the same helper from the test's vmtest-prepare header.

"$TESTING/common/prepare_rdma_loopback.sh"
trap 'rm -f "$VMTEST_DATA_DIR/tmp/ioutgt_rdma_test_bin"' EXIT

"$RUN_VM" "$TESTING/vmtest/ioutgt_rdma_loopback.sh"

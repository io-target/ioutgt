#!/bin/bash
# vmtest-desc: ioutgt RDMA verbs/CM + NVMe/RDMA rxe-loopback functional tests
# vmtest-requires: root
# vmtest-prepare: common/prepare_rdma_loopback.sh
set -u
# Run by path from the ioutgt tree: this file is
# ioutgt-nvme/testing/vmtest/<me>, so the testing dir is one level up.
TESTING="$(cd "$(dirname "$0")/.." && pwd)"
# The lib test harnesses (`ioutgt`'s for the neutral verbs/CM layer,
# `ioutgt-nvme`'s for the NVMe/RDMA transport) cannot be picked out in
# here: cargo drops several <crate>-<hash> executables into
# target/debug/deps and they all answer --list, so only cargo's own
# metadata distinguishes them. The host side selects them and publishes
# the paths, one per line, through the marker dir, the same channel
# run_interop.sh uses for the t/io_uring probe.
# Read it from the marker, not from the environment: only a fixed set of
# variables crosses into the guest (the runner's GUEST_ENV), so an IOUTGT_*
# override set here would never arrive. The launcher honours
# IOUTGT_RDMA_TEST_BIN on the host and writes the result below.
BINS="$(cat "${VMTEST_DATA_DIR:-/nonexistent}/tmp/ioutgt_rdma_test_bin" 2>/dev/null || true)"
for BIN in ${BINS:-<none>}; do
    [ -x "$BIN" ] && continue
    echo "[rdma] RESULT: FAIL (no test binary published at"
    echo "       \$VMTEST_DATA_DIR/tmp/ioutgt_rdma_test_bin, or $BIN missing)"
    echo "       run ioutgt-nvme/testing/run_rdma_loopback.sh -- it selects the lib test"
    echo "       harnesses with cargo and publishes them; IOUTGT_RDMA_TEST_BIN"
    echo "       overrides that choice, set on the HOST."
    exit 1
done
# Say which harnesses we got: with the paths chosen on the host there is
# otherwise no way to tell from the run whether an override took effect.
for BIN in $BINS; do
	echo "[rdma] test binary: $BIN"
done
echo "[rdma] loading rdma_rxe"
# shellcheck source=../common/rxe.sh
. "$TESTING/common/rxe.sh"
rxe_setup || echo "[rdma] rxe bring-up incomplete (no netdev/IP?) — proceeding"
ibv_devinfo 2>&1 | grep -E "hca_id|state:|link_layer" | head -6
# The CM loopback test connects to the rxe netdev's own IP; publish it.
if [ -n "${RXE_IP:-}" ]; then
	IOUTGT_RXE_IP="$RXE_IP"
	export IOUTGT_RXE_IP
fi
echo "[rdma] rxe ip=${IOUTGT_RXE_IP:-<none>}"
rc=0
for BIN in $BINS; do
	echo "[rdma] === running rxe_ tests: $(basename "$BIN") ==="
	"$BIN" --test-threads=1 --nocapture rxe_ || rc=1
done
echo "[rdma] rxe tests rc=$rc"
[ $rc -eq 0 ] && echo "[rdma] RESULT: PASS" || echo "[rdma] RESULT: FAIL"
exit $rc

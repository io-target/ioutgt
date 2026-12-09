#!/bin/bash
# Host-side preparation for ioutgt-nvme/testing/vmtest/ioutgt_rdma_loopback.sh.
#
# Picks the lib test harnesses holding the rxe_ tests — `ioutgt`'s (the
# neutral verbs/CM layer, ioutgt::rdma) and `ioutgt-nvme`'s (the NVMe/RDMA
# transport) — and publishes their paths, one per line, through the marker
# dir. The guest cannot do this itself: cargo drops several <crate>-<hash>
# executables into target/debug/deps and they all answer --list, so only
# cargo's metadata tells them apart.
#
# IOUTGT_RDMA_TEST_BIN pins specific harnesses (whitespace-separated; a
# bisect, a build from elsewhere) and skips the cargo query.
set -eu
TESTING="$(cd "$(dirname "$0")/.." && pwd)"   # this package's testing dir
TOP="$(cd "$TESTING/../.." && pwd)"            # workspace root: Cargo.toml, target/
cd "$TOP"
. "$TESTING/common/vmtest.sh"     # VMTEST_DATA_DIR

BINS="${IOUTGT_RDMA_TEST_BIN:-}"
if [ -z "$BINS" ]; then
    for pkg in ioutgt ioutgt-nvme; do
        BIN=$(cargo test -p "$pkg" --no-run --message-format=json |
            jq -r 'select(.executable != null and .target.kind == ["lib"]) | .executable' | tail -1)
        [ -n "$BIN" ] || {
            echo "FAIL: no $pkg lib test binary built" >&2
            exit 1
        }
        BINS="$BINS $BIN"
    done
fi
for BIN in $BINS; do
    [ -x "$BIN" ] || {
        echo "FAIL: rdma test harness $BIN is not executable" >&2
        exit 1
    }
done
mkdir -p "$VMTEST_DATA_DIR/tmp"
printf '%s\n' $BINS > "$VMTEST_DATA_DIR/tmp/ioutgt_rdma_test_bin"
echo "published rdma test harnesses:" $BINS

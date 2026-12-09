#!/bin/bash
# vmtest-desc: ioutgt NVMe/RDMA `nvme connect` bring-up over soft-RoCE (rxe)
# vmtest-requires: root
# vmtest-prepare: common/prepare_rdma_connect.sh
#
# Brings up a soft-RoCE device on the guest NIC, starts the ioutgt-nvme (rdma)
# target binary on it, and drives the in-kernel nvme-rdma host through
# discover -> connect -> identify -> a namespace read -> disconnect. The
# write-data path is not implemented yet (RD4), so IO here is read-only.
set -u
# Run by path from the ioutgt tree, so we can locate ourselves: this file
# is ioutgt-nvme/testing/vmtest/<me>, making the testing dir one level up
# and the workspace root two more. The target binary is built on the host
# by ioutgt-nvme/testing/run_rdma_connect.sh and reached over 9p at its
# host path.
TESTING="$(cd "$(dirname "$0")/.." && pwd)"
REPO_TOP="$(cd "$TESTING/../.." && pwd)"
BIN="$REPO_TOP/target/debug/ioutgt-nvme"
[ -x "$BIN" ] || {
    echo "[rdma] RESULT: FAIL (no target binary at $BIN)"
    echo "       run ioutgt-nvme/testing/run_rdma_connect.sh, which builds it"
    exit 1
}
NQN="nqn.2025-01.io.ioutgt:rdma"
PORT=4420
LOG=/tmp/ioutgt-rdma.log

fail() { echo "[rdma] RESULT: FAIL ($*)"; exit 1; }

# Namespace devices present right now, sorted, one per line. Not
# `ls /dev/nvme*n*`: with none present the glob does not expand, ls gets
# the literal pattern and exits 2 -- harmless here (sort still succeeds)
# but a script abort under `pipefail`. Glob-safe and always succeeds.
nvme_ns_list() {
	local d
	for d in /dev/nvme*n*; do
		if [ -b "$d" ]; then printf '%s\n' "$d"; fi
	done | sort
}

echo "[rdma] loading rdma_rxe + nvme_rdma"
modprobe nvme_rdma 2>&1 || true
# shellcheck source=../common/rxe.sh
. "$TESTING/common/rxe.sh"
rxe_setup || fail "rxe bring-up (no netdev/IP)"
DEV="$RXE_DEV" IP="$RXE_IP"
ibv_devinfo 2>&1 | grep -E "hca_id|state:|link_layer" | head -6

# Start the target on the rxe IP. Stream its log live (so a hang/panic is
# visible in the vmtest console, not hidden until cleanup).
echo "[rdma] starting target: $BIN --transport rdma --listen $IP:$PORT --subsys-nqn $NQN"
RUST_LOG=debug RUST_BACKTRACE=1 "$BIN" --transport rdma --listen "$IP:$PORT" --subsys-nqn "$NQN" --mem-size-mb 256 >"$LOG" 2>&1 &
TGT=$!
tail -f "$LOG" | sed 's/^/[tgt] /' &
TAILER=$!
cleanup() {
	nvme disconnect -n "$NQN" >/dev/null 2>&1 || true
	kill "$TGT" "$TAILER" 2>/dev/null || true
	echo "[rdma] --- full target log ---"; cat "$LOG" 2>/dev/null
}
trap cleanup EXIT
# Wait for the target to finish binding (the rxe GID/IP association can lag the
# netdev add, so bind_addr retries for up to a few seconds).
for _ in $(seq 1 70); do
	grep -q "nvme-rdma listening" "$LOG" && break
	kill -0 "$TGT" 2>/dev/null || { echo "[rdma] target died early:"; cat "$LOG"; fail "target exited"; }
	sleep 0.5
done
grep -q "nvme-rdma listening" "$LOG" || { echo "[rdma] target never listened:"; cat "$LOG"; fail "no listen"; }

echo "[rdma] === nvme discover ==="
timeout 20 nvme discover -t rdma -a "$IP" -s "$PORT" 2>&1 | head -20 || echo "[rdma] discover rc=$? (continuing)"

echo "[rdma] === nvme connect ==="
before=$(nvme_ns_list)
timeout 20 nvme connect -t rdma -a "$IP" -s "$PORT" -n "$NQN" 2>&1 || fail "nvme connect (rc=$?)"
udevadm settle 2>/dev/null || sleep 1
after=$(nvme_ns_list)
NS=$(comm -13 <(echo "$before") <(echo "$after") | head -1)
[ -n "${NS:-}" ] || fail "no namespace device appeared after connect"
echo "[rdma] connected namespace: $NS"

echo "[rdma] === nvme list / id-ctrl ==="
nvme list 2>&1 | head
nvme id-ctrl "$NS" 2>&1 | grep -E "^mn|^sn|^vid|subnqn" | head || fail "id-ctrl"

echo "[rdma] === namespace write + read-back verify (IO data path) ==="
dd if=/dev/urandom of=/tmp/w.bin bs=4096 count=256 2>/dev/null
dd if=/tmp/w.bin of="$NS" bs=4096 count=256 oflag=direct conv=fsync 2>&1 || fail "namespace write"
dd if="$NS" of=/tmp/r.bin bs=4096 count=256 iflag=direct 2>&1 || fail "namespace read"
cmp /tmp/w.bin /tmp/r.bin || fail "write/read data mismatch"
echo "[rdma] write+read verify OK (1 MiB)"

# A quick fio data-integrity pass over the namespace (crc32c verify) if present.
if command -v fio >/dev/null; then
	echo "[rdma] === fio --verify (4k/64k randwrite) ==="
	fio --name=v --filename="$NS" --direct=1 --rw=randwrite --bs=4k --size=8m \
	    --verify=crc32c --do_verify=1 --verify_fatal=1 --group_reporting 2>&1 \
	    | grep -iE "err=|verify|IO error" | head || fail "fio verify"
fi

# Reconnect churn: exercises the CM Disconnected path (cm_id prune) and the
# per-queue teardown drain. Each cycle disconnects all controllers, so the
# target sees Disconnected for the admin + IO queues, then reconnects.
echo "[rdma] === reconnect soak (8x) ==="
nvme disconnect -n "$NQN" >/dev/null 2>&1 || true
udevadm settle 2>/dev/null || sleep 1
for i in $(seq 1 8); do
	nvme connect -t rdma -a "$IP" -s "$PORT" -n "$NQN" 2>&1 || fail "reconnect $i"
	nvme disconnect -n "$NQN" >/dev/null 2>&1 || true
done
udevadm settle 2>/dev/null || sleep 1
# Final connect must still work + read after the churn.
before2=$(nvme_ns_list)
nvme connect -t rdma -a "$IP" -s "$PORT" -n "$NQN" 2>&1 || fail "post-soak connect"
udevadm settle 2>/dev/null || sleep 1
after2=$(nvme_ns_list)
NS2=$(comm -13 <(echo "$before2") <(echo "$after2") | head -1)
[ -n "${NS2:-}" ] || fail "post-soak no namespace appeared"
dd if="$NS2" of=/dev/null bs=4096 count=64 iflag=direct 2>&1 || fail "post-soak read"
echo "[rdma] reconnect soak OK"

# Traffic-based keep-alive (CTRATT.TBKAS). Every RDMA IO queue reports its
# traffic to the controller's keep-alive check, so the controller advertises
# TBKAS, and a host with IO in flight stops sending Keep Alive. Reconnect with
# a short KATO (target expiry: 2*KATO + one tick = 5 s of silence) and check
# both halves: IO alone holds the controller up, and the host's own Keep
# Alives do while idle.
KATO_S=2
PHASE_S=12
# Fail if the host reset, reconnected or lost the controller since dmesg
# line $2 (the count taken before the phase).
assert_undisturbed() {
	local what="$1" since="$2" new
	new=$(dmesg | sed -n "$((since + 1)),\$p")
	if echo "$new" | grep -qiE "Removing ctrl|reconnect|Reconnecting|keep.alive|error recovery|resetting controller|connection lost"; then
		echo "$new" | tail -30
		fail "controller disturbed during $what"
	fi
	grep -q "KeepAliveExpired" "$LOG" && fail "target expired the controller during $what"
	nvme id-ctrl "$NS3" >/dev/null 2>&1 || fail "admin queue dead after $what"
	echo "[rdma] $what: controller undisturbed"
}
echo "[rdma] === TBKAS: advertised; IO and idle Keep Alive hold the controller (kato=${KATO_S}s) ==="
nvme disconnect -n "$NQN" >/dev/null 2>&1 || true
udevadm settle 2>/dev/null || sleep 1
before3=$(nvme_ns_list)
timeout 20 nvme connect -t rdma -a "$IP" -s "$PORT" -n "$NQN" --keep-alive-tmo="$KATO_S" 2>&1 ||
	fail "nvme connect (kato=$KATO_S)"
udevadm settle 2>/dev/null || sleep 1
after3=$(nvme_ns_list)
NS3=$(comm -13 <(echo "$before3") <(echo "$after3") | head -1)
[ -n "${NS3:-}" ] || fail "no namespace after the kato=$KATO_S connect"
ctratt=$(nvme id-ctrl "$NS3" -o json 2>/dev/null |
	sed -n 's/.*"ctratt"[[:space:]]*:[[:space:]]*\([0-9]*\).*/\1/p' | head -1)
[ -n "$ctratt" ] || fail "could not read ctratt from id-ctrl"
[ $((ctratt & 64)) -ne 0 ] || fail "CTRATT.TBKAS (bit 6) not advertised (ctratt=$ctratt)"
echo "[rdma] CTRATT.TBKAS advertised (ctratt=$ctratt)"
mark=$(dmesg | wc -l)
end=$((SECONDS + PHASE_S))
while [ "$SECONDS" -lt "$end" ]; do
	dd if="$NS3" of=/dev/null bs=4k count=256 iflag=direct status=none 2>/dev/null ||
		fail "IO failed in the busy phase (controller torn down?)"
	sleep 0.2
done
assert_undisturbed "busy phase (${PHASE_S}s of IO, no Keep Alive)" "$mark"
mark=$(dmesg | wc -l)
sleep "$PHASE_S"
assert_undisturbed "idle phase (${PHASE_S}s, Keep Alive only)" "$mark"

echo "[rdma] RESULT: PASS"
exit 0

# Roadmap

Today ioutgt is an interop-verified NVMe/TCP and NVMe/RDMA target for
stock Linux hosts. Current performance vs kernel nvmet is in the README
tables. This file lists what comes next, by area. Status reflects
commit `e12c64b`.

## 1. Performance

Measure each step on its own (method: [`benchmark-plan.md`](../ioutgt-nvme/docs/benchmark-plan.md),
notes: [`perf-notes.md`](../ioutgt-nvme/docs/perf-notes.md)).

| Item | Status |
|------|--------|
| Direct-to-slot H2C recv (`MSG_WAITALL` into the slot, ≥ 16 KiB) | done 2026-06-11: −44% target cycles/IOP on 128 KiB writes |
| Provided-buffer recv ring + multishot recv (`--recv-buf-mb`) | done 2026-06-27 (5e4b22f, f71a665), opt-in. Exclusive with direct-to-slot recv on one connection |
| Fixed buffers: pool arena registered, `READV_FIXED`/`WRITEV_FIXED` disk IO, fixed files | done 2026-06-26/27 (3c74d30, df3acb1, b4e8dd6, 3a5f1f0); RDMA arena 3639fa9 |
| `SENDMSG_ZC` with notification-gated reuse (`--send-zc`) | done, opt-in. Real-NIC A/B in `ioutgt-nvme/docs/perf-notes.md` (less DRAM per byte); stays default-off because loopback always copies and small IO pays for page pinning |
| Per-queue / per-thread stats in `GET_STATS` | done 2026-06-12 |
| `RECV_ZC` (zcrx) | open: needs NIC header-data split + flow steering |
| Recv/send budget tuning; second IOPOLL ring per thread for disk ops; `OpEntry` slab/waker micro-costs | open |

## 2. Benchmark vs kernel nvmet

Done as real-wire A/B runs (README tables): `ioutgt-nvme/testing/run_fio_perf.sh`
drives `ioutgt-nvme/testing/two_nic/realwire_{tcp,rdma,spdk}.sh`. Still open from
the original plan: CPU-per-IOP, p99 latency and flamegraphs for both
targets, and the 128 KiB / 70/30 mix workloads (see
[`benchmark-plan.md`](../ioutgt-nvme/docs/benchmark-plan.md)).

## 3. New transports

The transport contract ([`ioutgt/docs/architecture.md`](../ioutgt/docs/architecture.md)
§5) and the shared
`ioutgt::harness` make a transport a set of six pieces on its own
`SlotArray<C>` + `SendList<W>`. `ioutgt-nvme::tcp` and
`ioutgt-nvme::rdma` are the templates.

| Transport | Status |
|-----------|--------|
| NVMe/RDMA (`ioutgt-nvme::rdma`) | done (M15–M17) |
| NBD (`ioutgt-nbd`) | next. Simple wire protocol; the 64-bit cookie lives in the slot like the CID. A good test of the abstraction because it is not NVMe-shaped (mapping: `ioutgt/docs/architecture.md` §5.1) |
| iSCSI (`ioutgt-iscsi`) | last. Largest surface (login, task management, R2T-like Data-Out); slots map via ITT |

## 4. Protocol/robustness backlog

Done:

- Queue-depth overrun: no longer a termination. TCP parks the recv loop
  until a tag frees (4a652e5, `handle_capsule_cmd`); RDMA parks up to
  the slot count more commands; beyond that (host exceeded the
  negotiated depth) the queue fails. DDGST mismatch → per-command
  `DATA_XFER_ERROR`.
- Host ACLs (`allow_any_host` + `allowed_hosts` from the config file,
  enforced at Connect; f4793da).
- Several ports from one config file: one process per port (453b4e2).
- bdev discard / Write Zeroes via `IORING_OP_URING_CMD` and fallocate
  (`ioutgt-nvme/testing/vmtest/ioutgt_bdev_discard.sh`).
- bdev LBA size from the device (`BLKSSZGET` / `STATX_DIOALIGN` /
  `st_blksize`, floor 512 B).
- `npwg`/`nows` and other topology hints from the device
  (`Backend::topology`; `ioutgt-nvme/testing/vmtest/ioutgt_bdev_topology.sh`).
- IO-queue teardown on controller removal: keep-alive expiry or the
  admin queue closing marks the controller's shared `Liveness` gone, and
  every IO queue, TCP and RDMA, closes on its next liveness tick
  (`ioutgt-nvme/src/liveness.rs`; nvmet: `nvmet_ctrl_fatal_error` →
  `delete_ctrl`). The same tick gives RDMA traffic-based keep-alive, so
  RDMA controllers advertise `CTRATT.TBKAS` too.

Open:

- RAE semantics on log pages; real SMART / error-log content; Get Log
  Page offset beyond discovery.
- **Persistent discovery controllers**: bump genctr on subsystem
  add/remove (today fixed at 1), fire DISC_CHANGE AEN to connected
  discovery controllers (nvmet: `nvmet_port_disc_changed`), and set
  OAES.DISC_CHANGE on discovery controllers (the host masks AEC against
  OAES). One work item; matters once runtime subsystem add lands.
- **Wildcard traddr in discovery log entries**: bound to `0.0.0.0` (the
  default `--listen`), the target advertises `0.0.0.0`, which
  `nvme connect-all` would dial. nvmet substitutes the connection's
  local address (`nvmet_tcp_disc_port_addr`); do the same, and derive
  `adrfam` (hardcoded IPv4) from that address.
- Host ACL changes through the control API (today config file only).
- Multiple ports in **one** process; today each port is its own
  process. The model is already port-shaped (`PortConfig` has its own
  address and subsystem map), so the work is: one accept loop per port
  on the control thread routing into the *shared* queue threads,
  per-port discovery log pages, and port identity in `GET_STATS`. Queue
  threads and the registry need no change: controllers are keyed by
  (subsystem, host), not by port.
- TLS (kTLS or userspace) for NVMe/TCP.
- NVMe passthrough: skip nvmet-style controller passthru; a `/dev/ng`
  uring_cmd IO backend is the interesting slice.
- Metadata/PI formats, Write Protect, reservations: on demand.
- **Disk-IO seam (safe `Backend::read_segs`/`write_segs`).** Both are
  `unsafe fn` today: raw io_uring ops keep only the SQE alive, so buffer
  validity rests on the caller (slot `Executing`, then teardown
  quiesce-or-leak). A fully safe version needs the op itself to own the
  buffer lease until its terminal CQE.

## 5. Operational

| Item | Status |
|------|--------|
| CI (fmt, clippy, MSRV, workspace tests) | done: `.github/workflows/ci.yml` (a6754c0) |
| Prometheus text endpoint on the control socket (reuse the per-thread stats JSON) | open |
| Graceful shutdown command (drain + SHST_COMPLETE on all controllers) | open |
| Packaging: systemd unit; config reload via control socket | open |
| libFuzzer targets from the seeded fuzz drivers; ASAN job; VM suite as a manual CI gate | open |

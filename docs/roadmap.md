# Roadmap

Today ioutgt is an interop-verified NVMe/TCP and NVMe/RDMA target for
stock Linux hosts. Current performance vs kernel nvmet is in the
[`ioutgt-nvme/README.md`](../ioutgt-nvme/README.md#performance) tables.
This file lists what comes next, by area. Status reflects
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

Done as real-wire A/B runs ([`ioutgt-nvme/README.md`](../ioutgt-nvme/README.md#performance)
tables): `ioutgt-nvme/testing/run_fio_perf.sh`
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
| CI (fmt, clippy, MSRV, `ioutgt` without rdma-core, workspace tests, `cargo publish --dry-run -p ioutgt`) | done: `.github/workflows/ci.yml` (a6754c0; five jobs since the per-package split) |
| Prometheus text endpoint on the control socket (reuse the per-thread stats JSON) | open |
| Graceful shutdown command (drain + SHST_COMPLETE on all controllers) | open |
| Packaging: systemd unit; config reload via control socket | open |
| libFuzzer targets from the seeded fuzz drivers; ASAN job; VM suite as a manual CI gate | open |

## 6. Repository split (Phase 2)

Phase 1 is done: the workspace is two self-contained packages, `ioutgt`
(the library) and `ioutgt-nvme` (the NVMe target), each with its own
`docs/`, `testing/`, `README.md`, `CLAUDE.md` and licence files, and
`ioutgt` passes `cargo publish --dry-run`. Phase 2 cuts the repository
in two.

**Trigger:** the start of NBD work, the first frontend that is not
NVMe; it then builds against the library repository alone.

**Cut** (each in a fresh `git clone --no-local`, never in a working
checkout):

```sh
git filter-repo --subdirectory-filter ioutgt        # -> io-target/ioutgt
git filter-repo --subdirectory-filter ioutgt-nvme   # -> io-target/ioutgt-nvme
```

`io-target/ioutgt` becomes the library: the first result is pushed over
it. A new `io-target/ioutgt-nvme` takes the second.

**Dependency:** `ioutgt-nvme` depends on a git tag of the library,

```toml
ioutgt = { git = "https://github.com/io-target/ioutgt", tag = "v0.1.0", version = "0.1.0", default-features = false, features = ["control", "harness"] }
```

(the dev-dependency names the same source with `features =
["test-helpers"]`), and a developer working on both overrides it
locally, uncommitted, in `ioutgt-nvme/.cargo/config.toml`:

```toml
[patch."https://github.com/io-target/ioutgt"]
ioutgt = { path = "../ioutgt" }
```

The patch must name a different checkout than the git source; cargo
refuses a patch that points at the same one. A crates.io release can
replace the tag later.

**Rehearsal (2026-12-09)**, both cuts in scratch clones of
`reorg-two-crates`:

- Library: the cut manifest fails to parse ("failed to find a workspace
  root"). After inlining the keys below,
  `cargo test --no-default-features --features control,harness` passes
  (176 tests, as in the workspace), `cargo publish --dry-run` passes,
  and `cargo fmt --check` is clean without the root `rustfmt.toml`. Only
  12 commits survive the filter: the package directory dates from
  70d5411, and the history of the crates it merged (`crates/ioutgt-*`)
  does not follow.
- NVMe: the same parse failure, then the `path = "../ioutgt"`
  dependencies. After inlining its keys and switching both `ioutgt`
  dependencies to a git tag of the cut library (with the patch above
  pointing at a second local checkout), `cargo build
  --no-default-features` and `cargo test` pass (222 tests).

`workspace = true` keys to inline at cut time (values from the root
`Cargo.toml`):

| Manifest | Section | Keys |
|---|---|---|
| `ioutgt/Cargo.toml` | `[package]` | `version`, `edition`, `rust-version`, `license`, `repository`, `authors`, `categories` |
| `ioutgt/Cargo.toml` | `[dependencies]` | `io-uring`, `libc`, `slab`, `tokio` (`default-features = false` plus its own `features`), `serde` (`features = ["derive"]`), `serde_json`, `tracing`, `core_affinity`, `sideway` (`=0.4.3`), `rdma-mummy-sys` |
| `ioutgt/Cargo.toml` | `[dev-dependencies]` | `tempfile` |
| `ioutgt/Cargo.toml` | `[lints]` | `workspace = true` → copy `[workspace.lints.rust]` and `[workspace.lints.clippy]` as `[lints.rust]` / `[lints.clippy]` |
| `ioutgt-nvme/Cargo.toml` | `[package]` | `version`, `publish` (`false`), `edition`, `rust-version`, `license`, `repository` (becomes the new repository's URL), `authors`, `keywords`, `categories` |
| `ioutgt-nvme/Cargo.toml` | `[dependencies]` | `clap` (`features = ["derive"]`), `crc32c`, `libc`, `serde` (`features = ["derive"]`), `serde_json`, `tokio` (`default-features = false` plus its own `features`), `tracing`, `tracing-subscriber` (`features = ["env-filter"]`), `zerocopy` (`features = ["derive"]`), `sideway` (`=0.4.3`), `rdma-mummy-sys` |
| `ioutgt-nvme/Cargo.toml` | `[dev-dependencies]` | `tempfile` |
| `ioutgt-nvme/Cargo.toml` | `[lints]` | as for the library |

Other things the cut leaves behind or breaks:

- `[profile.release]` (thin LTO, `debug = true`, `codegen-units = 1`)
  and `[profile.bench]` are in the root manifest: move them into
  `ioutgt-nvme/Cargo.toml` (profiles in a dependency are ignored).
- Root files neither cut keeps: `rustfmt.toml` and `.gitignore` (copy
  into both; the `vmtest/data/` pattern becomes `/testing/vmtest/data/`),
  `Cargo.lock` (commit one in `ioutgt-nvme`, which ships a binary), the
  root `README.md` and `CLAUDE.md` (each package's own take over), this
  roadmap (pick a home), and `.github/workflows/ci.yml` (split it: the
  library takes fmt/clippy, MSRV, the rdma-free job, its tests and the
  publish dry run; `ioutgt-nvme` takes fmt/clippy, MSRV, the TCP-only
  build with its dependency-tree check, and its tests).
- `ioutgt-nvme/testing/` scripts locate the workspace root two levels
  above the testing dir; after the cut it is one level. Every root
  derivation (paths under `ioutgt-nvme/testing/`):
  - `TOP="$(cd "$TESTING/../.." && pwd)"` (→ `$TESTING/..`):
    `run_interop.sh:8`, `run_affinity.sh:10`, `run_rdma_loopback.sh:10`,
    `run_rdma_connect.sh:11`, `run_rdma_compare.sh:14`,
    `run_spdk_connect.sh:11`, `run_vmtest.sh:35`,
    `ioutgt_xfstests.sh:70`, `common/prepare_rdma_loopback.sh:15`;
  - `_VMTEST_TOP` from `$_VMTEST_TESTING/../..`: `common/vmtest.sh:17`;
    `REPO_TOP` from `$TESTING/../..`: `vmtest/ioutgt_rdma_connect.sh:17`;
  - `$(dirname "$0")/../../..` (→ `../..`):
    `common/prepare_rdma_compare.sh:6`, `common/prepare_rdma_connect.sh:7`,
    `vmtest/local_fio_perf.sh:17`, `vmtest/ioutgt_rdma_compare.sh:23`;
  - the guest-side checkout probes, `${BASH_SOURCE[0]}/../../..` plus a
    check for `$top/ioutgt-nvme/testing/vmtest`:
    `common/ioutgt_guest.sh:26-27`, `vmtest/ioutgt_affinity.sh:44-45`.

  The `ioutgt-nvme/testing/` paths in the scripts (95 lines) become
  `testing/`.
- Relative doc links across packages break: 2 in the library
  (`../../ioutgt-nvme/docs/architecture.md`, `../../docs/roadmap.md`)
  and 13 in `ioutgt-nvme` (`../../ioutgt/docs/…`, `../ioutgt/`,
  `../../docs/roadmap.md`). Point them at the other repository's URL.
- The install line in the README (`cargo install --git
  https://github.com/io-target/ioutgt ioutgt-nvme`) moves to the new
  repository.

## 7. Library API before the next frontend

Writing the test-only block frontend (`ioutgt/tests/blk_common/mod.rs`)
against the library showed where a second real frontend would have to
repeat or work around something. None of it blocks the NVMe target.
Items 1, 2 and 4 are worth doing before NBD starts.

1. **The queue takes its resources only at `shutdown`.**
   `Queue::shutdown(self, unwedge, resources)` is the first time the
   queue sees the fd and connection permit. Between `start` and
   `shutdown` each transport guards them itself, so a panic does not
   close an fd number that leaked tasks still use, and counts the leak
   itself on `Teardown::Leaked`. `ioutgt-nvme` hand-rolls
   `ConnResources` (`tcp/connection.rs`); the blk frontend hand-rolls
   `Held`. Want: the queue takes the resources at `start` (or
   `install`) and owns the whole free/leak/count decision.
2. **Intake cannot be stopped except by poisoning.**
   `SlotArray::await_tag` wakes only on `release_tag` or `poison`. When
   the send path dies holding tags, a recv loop parked on tag
   exhaustion sleeps forever; the blk frontend forges a `Violation` to
   wake it. Want: `SlotArray::close_intake()` so `await_tag` returns
   `None`, or a "sender ended" signal from `Queue`.
   **Possible hang in NVMe/TCP, unverified:** its recv loop also parks
   in `await_tag` (`tcp/recv.rs`), and `send_task` only calls
   `shutdown(fd)` on a send error (`tcp/connection.rs`), which does not
   wake `await_tag`. A connection whose send path fails while intake
   waits on a full tag set might never tear down. Write a targeted test
   (tag set exhausted, then fail the sender) before changing code.
3. **TCP teardown pieces are per transport.** `close_on_poison`,
   `unwedge`, `wait_flushed` and `abort_connection` live in
   `ioutgt-nvme/src/tcp/connection.rs`; every TCP frontend needs the
   same set. Want: an `ioutgt::stream`-level helper for a raw fd giving
   the unwedge steps, the poison hook and the flush wait.
4. **Slot lease to backend needs a `RefCell` guard across an await,
   plus `unsafe`.** `Slot::data()` returns a `RefMut`, and
   `Backend::read_segs` / `write_segs` are `unsafe`, so every frontend
   carries `#[allow(clippy::await_holding_refcell_ref)]` and repeats a
   SAFETY argument that the slot's `Executing` state already
   guarantees. Want: safe `read_into_slot` / `write_from_slot` on the
   queue that check the state and own the borrow.
5. **`StreamReader` has no exact-length read.** Each stream frontend
   writes its own `fill`/`consume` loop for fixed headers and for
   payloads into a slot. Want: `StreamReader::read_exact(&mut [u8])`
   and a safe read into a slot lease.
6. **No no-op event link.** A transport with `Event = ()` still boxes
   two closures for `CtrlLink`. Want: `CtrlLink::none()` or
   `ConnHandles::stats_only(stats)`.
7. **TCP accept boilerplate.** `bind`/`accept`/`peer` and the
   `into_std()` to `OwnedFd` hand-off are identical in
   `ioutgt-nvme/src/tcp/transport.rs` and the blk frontend. Want: a
   small `harness` helper.
8. **`uring::ops::send` has no send-all.** A frontend that does not use
   `StreamSender` writes its own short-send resume loop.
9. **`GET_STATS` does not say whether a thread's pool is up.** The
   torn-down state is recognisable only as `fixed_bufs_free: null` with
   an empty `queues` list. Want: an explicit per-thread flag.
10. **`Reactor::register_buffer` is a safe `pub fn` that pins a raw
    pointer** (`ioutgt/src/uring/reactor.rs`). Make it `unsafe`, or
    crate-private behind `test-helpers`, before a real publish.

Not friction: in-order replies are a property of the blk test
protocol. NBD echoes cookies and needs no reorder step.

# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

ioutgt is a userspace NVMe/TCP storage target built on io_uring, in Rust
(edition 2024, MSRV 1.88, Linux ≥ 6.11). `docs/architecture.md` is the
authoritative as-built spec — thread model, reactor, command-slot
lifecycle, crate map, milestone status. Keep it updated when behavior
changes.

The project is still early-stage, with a public GitHub repo:
refactoring and public-API changes are fine when they improve the design
— no deprecation shims or backward-compatibility layers needed.

## Commands

```sh
cargo build --release -p ioutgt-nvme   # the target binary (--transport tcp|rdma)
cargo test --workspace            # unit + in-process integration suites
cargo test -p ioutgt-uring --test echo        # one integration test file
cargo test -p ioutgt-nvme io_verify           # filter by test name
cargo clippy --workspace --all-targets
cargo fmt --all
```

Lints are workspace-level (root `Cargo.toml`): `unsafe_op_in_unsafe_fn`
is deny; `missing_docs`, `undocumented_unsafe_blocks`, and
`clippy::cast_possible_truncation` are warn — new public items need doc
comments, new `unsafe` blocks need `// SAFETY:` comments. The release
profile keeps `debug = true` for perf/flamegraph work.

### VM interop (primary acceptance test)

```sh
testing/run_interop.sh            # full matrix: discover/connect, fio --verify, fs stage
testing/run_interop.sh ioutgt_fio # only the fio data-integrity stage
testing/run_affinity.sh           # multi-NUMA guest: spread_cpus placement (default-on)
```

Requires only [virtme-ng](https://github.com/arighi/virtme-ng) (`vng`) on
`PATH`. `testing/common/runner.sh` boots the VM, `testing/common/vt.sh` is
the in-guest helper library every guest test sources, and
`testing/common/vmtest.sh` is this project's config (`VMTEST_KERNEL`,
`VMTEST_NUMA_NODES`, `VMTEST_RWDIR` to share an extra directory into the
guest).
Knobs: `IOUTGT_BACKEND=memory|null|file`, `IOUTGT_ENABLE_KILL=1`
(kill/recovery), `IOUTGT_SOAK_ONLY=N` (reconnect-leak gate),
`IOUTGT_SEND_ZC=1` (zero-copy send path), `IOUTGT_IO_QUEUE_SIZE=N`
(advertised IO MAXCMD ceiling; set below the host's depth, e.g. 64, to
see the guest kernel clamp to N). The harness
binds port **14420**, not 4420 — 4420 is often owned by other targets on
a dev box. Host↔guest signalling goes through the 9p marker
directory, not env vars.

### Loopback load generator

```sh
cargo run --release --example loadgen -- \
    --addr 127.0.0.1:14420 --conns 4 --qd 32 --bs 4096 --secs 10 --rw randread
```

## Architecture

Nine crates (all but `ioutgt-nvme` under `crates/`) in a strict dependency DAG (full diagrams: architecture.md
§3). The two foundation leaves are `ioutgt-core` (the protocol-neutral
queue engine — slot array, buffer pool, permits, `Backend` trait, the
generic per-connection context `QueueCore<C>` (`QueueCore<Sqe>` for
NVMe, `QueueCore<NbdReq>` for a future NBD) — plus the structural
target model: subsystem/namespace tables, the controller registry, and
the engine sizing limits; zero dependencies) and `ioutgt-uring` (pure
IO: reactor + op futures + gather-send mechanics, zero protocol
knowledge). `ioutgt-nvme` layers the NVMe protocol on the engine:
sans-IO codec modules (bytes ↔ structs — shared by target, test
client, and the decoder fuzz test) plus command execution (dispatch,
admin/IO handlers, fabrics, CC/CSTS register state, and controller
liveness — keep-alive, TBKAS and the controller-gone fan-out, one tick
shared by both transports), mirroring kernel nvmet's `core.c`. `ioutgt-stream` is the
transport-shared, ZC-aware gather-send harness `StreamSender`, layered
above core + uring (walked end to end in `docs/stream-sender.md`).
`ioutgt-queue`, also above core + uring, is the transport-shared queue
lifetime `Queue<C, W>`: `install` allocates the slot engine and send list
and registers the pool arena as an io_uring fixed buffer, `start` spawns
one task per command slot, and `shutdown` drains the queue, or leaks it
together with the transport's resources when a backend op or send never
finishes. The frontends compose these, inside the `ioutgt-nvme` package
(`ioutgt-nvme/`): its `tcp` module (NVMe/TCP transport — reaches its
`Queue<Sqe, SendWork>` through `NvmeTcpQueue` and drives `StreamSender`)
and its `rdma` module (NVMe/RDMA transport, behind the default `rdma`
feature — a `Queue<Sqe, RdmaResp>` plus the verbs side `RdmaQueue` and its
reap loop), plus `ioutgt-backend` and `ioutgt-control`. The one
`ioutgt-nvme` binary (`--transport tcp|rdma`) assembles the target through
`tcp::spawn_target()` / `rdma::spawn_target()` (`ioutgt-nvme/src/tcp/mod.rs`,
`ioutgt-nvme/src/rdma/mod.rs`), running on the shared `ioutgt-harness`
queue-thread pool. The harness is protocol-neutral: it is generic over a
`Transport` that names its protocol's `Config` (in `TargetConfig<P>`'s
`proto`), per-bind `Port` state, admin-thread `Event` and `CtlOps`; the
NVMe side (`NvmeConfig` + nvmetcli loader, the port model `NvmePort`,
control ops, `list`/`stat` renderers) lives in `ioutgt-nvme`'s
`config`/`nvmet`/`target`/`ctl`/`client` modules. The last leaf,
`ioutgt-cpus`, provides locality-aware even CPU grouping (`spread_cpus`)
for topology-aware IO-thread pinning (used only by the binaries).

Threading: a control thread on plain Tokio does accept + ICReq handshake
+ first-Connect parse, then routes the connection to a pinned queue
thread by the `Route` the handshake returns (`Admin`, `Io(n)` → io thread
`n % N`, `Any` → round-robin); NVMe maps qid 0 → admin thread, qid n →
io thread `(n-1) % N`. Each queue
thread runs its own io_uring (`SINGLE_ISSUER | DEFER_TASKRUN`) under a
Tokio current-thread runtime with no Tokio IO driver; the reactor hooks
`on_thread_park` so idle waits become one `submit_and_wait` syscall.

Per connection, `run_queue()` (`ioutgt-nvme::tcp`) installs an
`ioutgt_queue::Queue`, which spawns one persistent task per command slot
("task per tag") and owns the drain-or-leak teardown; the recv loop, slot
tasks, and send loop never call each other — their only rendezvous is the
queue's slot engine and send list, which the recv and send paths reach
through `NvmeTcpQueue` (`ioutgt-nvme::tcp`): `claim_tag`/`submit` →
`await_command` → `dispatch::execute` → `begin_respond` + push a
`SendWork` → the `StreamSender` send loop drains `queue.send` →
`release_tag`. RDMA's `run_conn()` (`ioutgt-nvme::rdma`) installs the same
`Queue`, with one reap loop in place of the recv and send loops.

### Invariants — do not break

- **Zero steady-state allocation, zero locks, zero atomic RMW on the IO
  path.** All slots/buffers/tasks are preallocated at queue install.
- **Cross-thread communication into a queue thread goes only through its
  mailbox** (ioutgt-uring). Queue-thread handles are deliberately not
  `Send`; the type system enforces this rule.
- **The codec modules of `ioutgt-nvme` stay sans-IO**: no sockets, no
  async, no allocation-driven APIs in `spec`/`pdu`/`identify`/
  `fabrics`/`status`/`digest` — the decoder fuzz test and the
  control-thread handshake depend on it (`ioutgt-nvme/tests/layering.rs`
  scans those modules for IO/transport imports, since they share a package
  with the transports). `ioutgt-core` stays
  dependency-free and in particular must not depend on `ioutgt-uring`.
  (The transport-shared pieces that need both live in their own crates:
  the send harness `StreamSender` in `ioutgt-stream`, the queue lifetime
  in `ioutgt-queue`.)
- **Reactor cancellation safety**: the slab entry, not the op future,
  owns kernel-visible resources. A future dropped mid-flight orphans its
  entry; the entry is freed only on the terminal CQE. Anything touching
  `ioutgt-uring` op lifecycles must preserve this (stress-tested by
  `drop_stress.rs`).
- Protocol behavior mirrors kernel nvmet (`drivers/nvme/target/tcp.c`);
  `docs/nvmet-comparison.md` tracks the mapping. Errors produce C2HTermReq
  / NVMe status codes, never panics or silent closes.

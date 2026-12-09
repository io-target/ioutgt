# ioutgt-nvme Architecture Specification

Status: as-built spec of the NVMe target through M17 (§9). It covers
what `ioutgt-nvme` adds on the protocol-neutral `ioutgt` library: the
NVMe model, command execution, and the NVMe/TCP and NVMe/RDMA
transports. The engine, reactor, queue lifetime, harness, control plane
and transport contract are specified in
[`ioutgt/docs/architecture.md`](../../ioutgt/docs/architecture.md)
("library spec" below). Per-transport detail: [`nvme-tcp.md`](nvme-tcp.md),
[`nvme-rdma.md`](nvme-rdma.md). Next steps: [`roadmap.md`](../../docs/roadmap.md).

## 1. Bounded concurrency, NVMe-shaped

An NVMe queue has a fixed depth, set at Connect; the library's slot
engine is built on that bound (library spec §1). In NVMe terms:

| Rule | How |
|------|-----|
| Fixed slots | queue install allocates exactly `sqsize` slots |
| Tag = slot index | the transfer id (TCP TTAG, low 32 bits of the RDMA wr_id) is the slot index; the host CID is stored in the slot and echoed, so no CID→slot map exists |

## 2. Process and thread model

One process serves one port (N subsystems), on the library's thread
model (library spec §2): the control thread, `ioutgt-admin`, and
`ioutgt-io0..N-1`. The routing key is the NVMe queue id: qid 0 → the
admin thread (`Route::Admin`), qid n → IO thread `(n-1) % N`
(`Route::Io(n - 1)`), so the admin thread holds the admin queues of all
controllers. The qid is known only after transport setup (the first
Connect capsule on TCP, the CM CONNECT_REQUEST private data on RDMA),
which is why the handshake runs on the control thread.

NVMe/RDMA adds a thread `ioutgt-rdma-cm` for the `rdma_cm` event
channel (its fd parks on io_uring `POLL_ADD`, which plain Tokio cannot
do); it runs `ioutgt::rdma`'s CM listener. Its accepted queues go to the
same admin/IO threads.

## 3. Package map, cross-module call flow

`ioutgt-nvme` is one package: `src/lib.rs` plus one binary
`ioutgt-nvme --transport tcp|rdma`. It depends on `ioutgt` with default
features off and turns `ioutgt/rdma` on only from its own `rdma`
feature (default-on), so its `--no-default-features` (TCP-only) build
needs neither rdma-core nor libclang.

| Area | Modules |
|------|---------|
| sans-IO codec | `spec`, `pdu`, `identify`, `fabrics`, `status`, `digest`: bytes ↔ structs, shared by target, test client and the decoder fuzz test |
| command execution | `dispatch`, `admin`, `io`, `fabrics_exec`, `controller` (CC/CSTS register state), `liveness` (keep-alive, TBKAS, the controller-gone fan-out; it returns a verdict and the transport closes the queue), mirroring kernel nvmet's `core.c` |
| target model | `subsystem`, `registry`, `event` (`CtrlEvent`) |
| NVMe side of the harness | `config` (`NvmeConfig` + the nvmetcli loader `nvmet`), `target` (port model `NvmePort`, control ops, qid routing), `ctl` (`NvmeCtl`), `client` (`list`/`stat` renderers) |
| transports | `tcp` (NVMe/TCP) and `rdma` (NVMe/RDMA, feature `rdma`: `cmproto`, `admit` (`NvmeAdmit`), `sgl`, `flow`, `target`, `transport`) |

- The codec modules are **sans-IO**: no sockets, no async. They share a
  package with the transports, so no crate boundary enforces this;
  `ioutgt-nvme/tests/layering.rs` scans them for IO and transport
  imports (`tokio`, `ioutgt::uring`, `ioutgt::stream`, …) instead.
- The structural model (subsystems, namespaces, registry, `CtrlEvent`)
  is reached by the harness only through the `Transport` associated
  types (`Config = NvmeConfig`, `Port = NvmePort`, `Event = CtrlEvent`),
  and by the control server only through `CtlOps` (`NvmeCtl`).
- The `nvme_rdma_cm_*` private-data formats and the NVMe admission rule
  (`NvmeAdmit`) are this package's (`rdma::cmproto`, `rdma::admit`); the
  CM channel, listener, CQ reaping and WR helpers they plug into are
  `ioutgt::rdma` (library spec §6).

### 3.1 Assembly: the binary on the harness

`main()` parses flags (and optional `--config`) into an
`ioutgt_nvme::TargetConfig` (`ioutgt::harness::TargetConfig<NvmeConfig>`:
engine knobs plus `proto: NvmeConfig`), then calls `spawn_target()`
([`tcp/mod.rs`](../src/tcp/mod.rs)): a `--send-zc` kernel
probe plus `ioutgt::harness::spawn::<TcpTransport>()`.
`rdma::spawn_target()` ([`rdma/mod.rs`](../src/rdma/mod.rs))
passes `RdmaTransport` through the same `Transport` trait. Both set
`Config = NvmeConfig`, `Port = NvmePort`, `Event = CtrlEvent`,
`OWNER_KEY = "cntlid"`, and delegate `build_port`/`ctl_ops` to
[`target.rs`](../src/target.rs).

What `spawn()` then wires up (control loop, lazy pool, idle teardown,
dead threads) is the library's (library spec §2.1). The NVMe pieces:
`T::build_port()` builds the port model and a `Registry::new(cntlid
range)`; the admin thread offers each `CtrlEvent` to the live admin
connections, which filter at delivery (`NsChanged`: only the edited
subsystem). NVMe never returns `Route::Any`: `target::route_of` maps
qid 0 → `Admin`, qid n → `Io(n - 1)`. The idle grace is 30 s
(`--idle-teardown-secs`, `0` = never), longer than a host reconnect
(~10 s). `stat` prints `leaked_connections` when nonzero. While the
pool is down, a namespace change is a no-op for the threads (the edit is
already in the port model).

### 3.2 Queue thread: the NVMe task set

Each transport's `run_queue()` installs an `ioutgt::queue::Queue<Sqe,
W>` (library spec §3.1) and reaches it through its own type
(`NvmeTcpQueue` / `RdmaQueue`): a recv loop and a send task (TCP), or
one reap loop that does both (RDMA). Slot tasks run
`dispatch::execute`. On top of the library's task set every queue runs
the liveness tick:

```text
 liveness tick, every liveness_interval (TCP: a timer task; RDMA: the
   reap loop's backstop) → ctx.liveness_tick(take_activity()) → close
   the queue unless Alive
```

| Seam | What crosses it |
|------|-----------------|
| transport → engine | `QueueCore<Sqe>` / `SlotArray` API; send work type (`SendWork`, `RdmaResp`) is transport-owned |
| tcp → stream | `StreamSender` / `StreamReader`, driven by transport closures |
| nvme → backend | `Backend` trait behind `Arc<Namespace>` |
| control → protocol | `CtlOps::handle` / `stats_extra` (`NvmeCtl` → `Registry`, `Subsystem` add/remove) |
| transport → nvme | `dispatch::execute` + codec types; the codec does no IO, the reactor never sees a PDU |

## 4. Transports

| Transport | Summary |
|-----------|---------|
| NVMe/TCP ([`nvme-tcp.md`](nvme-tcp.md)) | nvmet-style PDU phase machine; in-capsule ≤ 16 KiB, single-R2T writes; CRC32C digests; gather send, opt-in `--send-zc`; opt-in recv ring `--recv-buf-mb` |
| NVMe/RDMA ([`nvme-rdma.md`](nvme-rdma.md)) | keyed SGLs (target posts RDMA READ/WRITE); in-capsule ≤ 4 KiB; CM thread; batched WR doorbells; adaptive `--poll` |

Both fill in the library's transport contract (library spec §5) and
share its NVMe state through the `config` and `target` modules. The
NVMe-specific parts of each piece:

- **Setup** (piece 1): NVMe/TCP reads qid from the first Connect capsule;
  NVMe/RDMA from the CM CONNECT_REQUEST private data. Both route by
  `target::route_of`: qid 0 → `Admin`, qid n → `Io(n - 1)`.
- **Recv path** (piece 3): tag exhaustion parks (TCP in `await_tag`; RDMA claims
  with `claim_tag` and parks the command in `parked`). nvmet avoids
  running dry by allocating 2 × sqsize commands; it does not wait. The
  liveness tick (§5) reads the queue's activity once per tick, so every
  submit path, Connect included, counts as traffic. A protocol
  violation terminates with C2HTermReq (TCP) or closes.
- **Slot task** (piece 4): a poisoned slot array (an illegal transition) closes
  the connection with an `error!` log and no C2HTermReq: TCP once per
  loop iteration, RDMA at the next event, since its `CommandFlow`
  refuses every call once the queue is poisoned and checks once per CQ
  poll. RDMA also poisons on a response or write-data READ completion
  with nothing in flight rather than releasing or resubmitting a slot.
- **Teardown** (piece 6): stopping intake is `ctx.close()`; on an admin queue
  this also marks the controller gone, so its IO queues close on their
  next liveness tick. Last, after `Queue::shutdown`, an admin queue's
  `ctx.retire()` takes the controller out of the registry, after the
  drain; a Connect that the drain lets run is refused (the queue is
  closing), so it cannot create a controller this would miss. A
  connection future dropped before that (panic, cancellation) still
  marks the controller gone through the `abandon_on_drop` guard, and
  removes it if the registry lock is free.

The sans-IO codec invariant holds for every transport, on top of the
library's (library spec §5).

### 4.1 NVMe/RDMA on the refactored base

The `ioutgt-nvme::rdma` module reuses `C = Sqe`, `QueueCore<Sqe>`, dispatch, the
controller model and discovery; `PortConfig.trtype =
TransportType::Rdma` sets the discovery TRTYPE. Its verbs/CM plumbing is
`ioutgt::rdma` (CM channel and listener, CQ reaping, wr_id and WR
posting helpers, WR stats); NVMe admits connect requests through
`NvmeAdmit`. Details: [`nvme-rdma.md`](nvme-rdma.md).

| Topic | As built |
|-------|----------|
| Work type | `RdmaResp`; no R2T (data movement is target-posted) |
| wr_id | `kind << 40 \| tag-or-recv-index` |
| Host write | keyed SGL → RDMA READ into the slot's pool lease → `submit` on completion; small writes in-capsule; tag/pool exhaustion parks the command |
| Host read | dispatch fills the slot → RDMA WRITE, then SEND with the CQE (QP ordering) |
| Release | after both signaled response completions are reaped |
| Memory | pool arena registered as an io_uring fixed buffer by `Queue::install` and as an MR by `RdmaQueue::new`; an early exit before the queue starts releases both, and after that only a clean `Queue::shutdown` does (a teardown timeout leaks them deliberately) |
| Wakeup | persistent multishot poll on the completion-channel fd + reactor park-probe |

## 5. NVMe model

```text
Port ──┬── Subsystem (NQN) ──┬── Namespace (nsid → Backend)
       │                     └── host ACL (allow_any_host, allowed_hosts)
       └── Discovery subsystem (nqn.2014-08.org.nvmexpress.discovery)

Controller (cntlid), created by fabrics Connect on the admin queue
  ├── CC/CSTS state machine (enable → ready, shutdown)
  ├── Liveness (one per controller, in the registry, held by every queue):
  │   live KATO (Set Features KATO updates it), TBKAS traffic mark, gone
  │   flag (set on admin close, keep-alive expiry, registry removal);
  │   control/timer path only
  ├── liveness tick on every queue (`liveness.rs`, KAS = 10 s units):
  │   admin expires the controller after 2×KATO + one tick of silence;
  │   IO publishes its traffic (CTRATT.TBKAS, every NVM controller, TCP
  │   and RDMA) and closes once the controller is gone
  ├── AER: AERL = 3 (4 outstanding); Namespace Attribute Changed
  └── queues: admin + IO; NUM_QUEUES grants min(requested, IO threads)
```

Queue teardown (like nvmet's `percpu_ref`): fail parked AERs first
(`ConnCtx::close`, like `nvmet_async_events_failall`; missing it leaked
per disconnect), fail reads parked on the buffer pool (`BufPool::close`;
missing it leaked the connection whenever a host vanished mid-burst on a
full pool), drain `executing` to zero, leak if a backend never returns,
then retire the controller (admin queue only).

The KATO is granted in whole seconds, rounded up, as nvmet does. The
liveness interval is KATO/2 clamped to 250 ms..5 s (5 s at KATO 0),
re-read before every wait. Without a controller it is 250 ms (before
Connect, and on an IO queue), or 5 s on an admin queue whose Connect
failed, which has nothing to check. An IO queue follows a gone controller at its
next tick on TCP, and at its next 1 s backstop on RDMA, which checks the
gone flag between ticks; an IO-queue Connect to a controller already
marked gone (it stays in the registry until its admin queue has
drained) is refused as one to an unknown cntlid. A tick already asleep keeps the interval it
went to sleep with, so after Set Features KATO the admin tick counts
silence only from 5 s after the change: an IO tick still asleep on the
old interval reports its traffic before the new limit applies.

Namespace table: an `Arc` snapshot behind a generation counter; each
connection checks it with one atomic load per command. A change fires
the Namespace Attribute Changed AEN (Identify sets OAES.NS_ATTR, or
Linux never enables it).

Values follow nvmet where interop needs it (SQES/CQES, AERL, VWC); CAP,
VS, KAS and MDTS differ, see
[`nvmet-gap-analysis.md`](nvmet-gap-analysis.md). Identify NS reports
the backend's `topology()` (library spec §7) like nvmet's
`nvmet_bdev_set_limits`.

| Class | Commands |
|-------|----------|
| Admin | Identify CNS 0x00–0x03; Get Features (NUM_QUEUES, KATO, async event config, VWC); Set Features (NUM_QUEUES, KATO, async event config, host ID); Keep Alive; AER; Get Log Page (error, SMART, FW slot, changed NS, discovery) |
| Fabrics | Connect; Property Get/Set (CAP, VS, CC, CSTS) |
| IO | Read, Write, Flush, Write Zeroes, DSM deallocate (ONCS); VWC always present |

## 6. Buffers per transport

The pool itself is the library's (library spec §8). How NVMe uses it:

| Concern | As built |
|---------|----------|
| Lease calls | IO reads `lease_await` (parks; refused once teardown closes the pool); write payloads and admin data `lease_or_owned` (heap fallback, never blocks the recv loop); RDMA `try_lease` (command parks) |
| Recv (TCP) | RECV into a 64 KiB scratch, copy into the slot; H2C tails ≥ 16 KiB (`H2C_DIRECT_MIN`) go **straight to the slot** (`recvmsg` + `MSG_WAITALL`). Opt-in `--recv-buf-mb`: per-connection provided-buffer ring + multishot recv |
| Send (TCP) | one gather `SENDMSG` per batch; opt-in `--send-zc` (`SENDMSG_ZC`, size-gated, copy fallback) |
| RDMA | target-posted READ/WRITE on the registered arena; in-capsule ≤ 4 KiB |

MDTS is 128 KiB (`MDTS_BYTES`). The pool is `--queue-buf-mb` (8 MiB
default), smaller than depth × MDTS on purpose. The admin pool is sized
so its leases never block.

## 7. Control ops and configuration

**Control socket**: the library's server (library spec §9), default
`$XDG_RUNTIME_DIR/ioutgt.sock` (else `/tmp/ioutgt.sock`; `ioutgt-rdma.sock`
for `--transport rdma`), `--control-socket` to override. Client:
`ioutgt-nvme ctl '<json>'`, `ioutgt-nvme list`, `ioutgt-nvme stat [-i N
| --clear]`.

The NVMe ops are the `ctl` module (`NvmeCtl`, built by
`target::ctl_ops`), which also adds `controllers`, `controller_info` and
`subsystems` to the `GET_STATS` reply. Each queue in a thread's
`GET_STATS` snapshot reports its owner id under `cntlid`
(`OWNER_KEY`). The `list` and `stat` renderers are the `client` module,
built on the harness's `ctl_request`; `list` shows each IO thread's CPU
group, so NIC IRQs can be steered.

| Op | Effect |
|----|--------|
| `ADD_NAMESPACE`, `REMOVE_NAMESPACE` | runtime change via mailboxes + typed `CtrlEvent` AEN scoped to the edited subsystem; hosts rescan without reconnect |
| `LIST_NAMESPACE` | namespaces per subsystem |
| `LIST_CONTROLLER` | live controllers: queues, thread ids, KATO (the live value, after any Set Features), namespaces |
| `GET_STATS` | the library's (library spec §9), plus the fields above |

**Config file**: `--config` takes kernel nvmet's schema (`nvmetcli
save`, `/etc/nvmet/config.json`), parsed by `ioutgt_nvme::nvmet` and
validated before any thread starts.

- Each port of the binary's fabric gives a listen address. Several ports
  → `ioutgt_nvme::config::apply_file()` forks one process per port
  (`ioutgt::harness::fork_per_port`), before any thread exists (fork is
  only safe single-threaded). The parent
  keeps the lowest portid and the socket path; children use
  `<socket>.port<id>`, disjoint cntlid ranges, and `PDEATHSIG`.
- Subsystems carry host ACLs (checked at Connect), serial/model, and
  file namespaces (`device.path`; `device.uuid` fixes the identity).
- The file owns the target model; engine tuning (threads, buffers,
  digests, pinning) stays on CLI flags, like nvmet configfs vs module
  parameters.

CPU pinning (library spec §10) is on by default; `--no-pin` turns it
off. With fixed routing `(n-1) % N`, host per-CPU queues meet matching
target cores.

## 8. Testing strategy

| Layer | What |
|-------|------|
| Unit | per module; PDU codec round-trips, digest vectors, re-feed at every fragment size down to 1 byte (`ioutgt-nvme/tests/codec.rs`) |
| Fuzz | seeded decoder torture (`ioutgt-nvme/tests/decoder_fuzz.rs`) |
| Layering | sans-IO NVMe codec (`ioutgt-nvme/tests/layering.rs`) |
| Integration | `ioutgt-nvme/tests/`: Rust client on the same codec, localhost; malformed frames, mid-R2T disconnect, ZC, recv ring, ACLs, multi-port, idle teardown |
| VM interop (primary) | `ioutgt-nvme/testing/run_interop.sh`: virtme-ng guest runs nvme discover/connect/id-*, fio `--verify=crc32c`, disconnect against `10.0.2.2:14420` (not 4420, often taken), digest × queue-count. See [`testing/README.md`](../testing/README.md) |
| Performance | real-wire A/B vs nvmet: `ioutgt-nvme/testing/run_fio_perf.sh` (see [`benchmark-plan.md`](benchmark-plan.md)) |

The library's own layers (layering of `ioutgt`, reactor, queue, the
`blk` frontend) are in library spec §11.

## 9. Milestones

| # | Deliverable | Status |
|---|-------------|--------|
| M0 | workspace + this doc | done |
| M1 | `ioutgt::uring` reactor | done — echo 0.065 syscalls/op |
| M2 | `ioutgt-nvme` codec | done — 1-byte fragmentation torture |
| M3 | core model + handshake | done — end-to-end pipeline test |
| M4 | fabrics + admin | done — discover/connect from VM, digest matrix |
| M5 | IO path (R2T, digests) | done — VM fio --verify, both digest modes |
| M6 | file/block backend | done — O_DIRECT on ext4; bdev discard/topology tests (loop, scsi_debug) |
| M7 | control plane + config | done — hot-add reaches a connected host via AEN |
| M8 | hardening + fuzz | done — abuse suite, kill-recovery, RSS-gated soak |
| M9 | performance pass | partly done — batched send 4.2×, gather send +22% 128K read BW, direct-to-slot recv −44% cycles/IOP 128K write |
| M10 | docs + nvmet benchmark | done — real-wire A/B tables in [`README.md`](../README.md#performance) |
| M11 | transport-abstraction refactor | done — `slotq`, generic `QueueCore<C>`, contract (library spec §5) |
| M12 | shared send harness | done — `StreamSender` |
| M13 | shared recv byte-source | done — `StreamReader` |
| M14 | multi-transport harness | done — `ioutgt::harness` + `Transport` trait |
| M15 | NVMe/RDMA transport | done — `sideway` verbs, `rdma-mummy-sys` CM; rxe (VM) and mlx5 interop |
| M16 | NVMe/RDMA performance | done — fixed-buffer arena, park-probe, in-capsule writes; ≥ nvmet-rdma on every single-job phase (64k +38-44%, 4k within ±3%) |
| M17 | adaptive `--poll` (RDMA) | done — busy-poll while busy (+200 µs grace); qd1 latency randread 52.6 → 43.1 µs, randwrite 39.5 → 29.4 µs, qd128 unchanged; admin exempt |

Landed after M17: nvmetcli config, one process per port, host ACLs,
TBKAS (TCP, later RDMA), volatile write cache, bdev discard / write-zeroes /
LBA size / topology, recv ring, fixed-buffer disk IO and ZC send.

## 10. Risks

| Risk | Mitigation |
|------|-----------|
| Enable sequencing vs real hosts | nvme-cli in the VM matrix |
| R2T corruption | fragmentation torture; fio --verify; mid-R2T kill tests |

The engine's risks (reactor orphans, io-uring crate gaps, DEFER_TASKRUN
park subtleties) are in library spec §13.

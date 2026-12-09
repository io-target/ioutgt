# ioutgt Architecture Specification

Status: as-built spec through M17 (§12). Next steps:
[`roadmap.md`](roadmap.md). This doc covers the transport-neutral
engine; per-transport detail is in [`nvme-tcp.md`](nvme-tcp.md) and
[`nvme-rdma.md`](nvme-rdma.md).

## 1. The core idea: bounded concurrency

An NVMe queue has a fixed depth, set at Connect. ioutgt builds its
scheduling on that bound (like SPDK's request tracker, in async Rust):

| Rule | How |
|------|-----|
| Fixed slots | queue install allocates exactly `sqsize` slots (`SlotArray<C>`, `ioutgt::engine::slotq`) |
| Task per tag | one persistent task per slot loops: wait for command → dispatch → wait for backend → queue response → return tag |
| Tag = slot index | the transfer id (TCP TTAG, low 32 bits of the RDMA wr_id) is the slot index; the host CID is stored in the slot and echoed, so no CID→slot map exists |
| Cheap wakeups | same-thread `Cell<Option<Waker>>`: no atomics, channels or allocation |

Steady-state IO path: **zero allocations, zero atomic RMW, zero locks**.

## 2. Process and thread model

One process serves one port (N subsystems):

```text
process
├── "ioutgt-control"   Tokio current-thread: accept, handshake → Route,
│                      UDS control plane; routes Admin → admin,
│                      Io(n) → IO thread n % N, Any → round-robin
│                      (NVMe: qid 0 → Admin, qid n → Io(n-1))
├── "ioutgt-admin"     own ring; admin queues of all controllers;
│                      never pinned
└── "ioutgt-io0..N-1"  own ring, slots, buffers; pinned per §10
```

The handshake runs on the control thread because the qid is known only
after transport setup (blind round-robin would put admin queues on IO
threads), and handshake traffic is low-rate. The finished connection
becomes a transport `Conn`, which is mailed to its queue thread. That
thread owns it until it closes.

**Mailbox rule.** The only way into a queue thread is its mailbox
(`ioutgt::uring::mailbox`): a mutex-protected queue plus an eventfd
doorbell. The queue thread keeps a read armed on the eventfd in its
ring, so a doorbell wakes it even inside `io_uring_enter`. Queue-thread
handles are not `Send`; only the mailbox sender crosses threads.

NVMe/RDMA adds a thread `ioutgt-rdma-cm` for the `rdma_cm` event
channel (its fd parks on io_uring `POLL_ADD`, which plain Tokio cannot
do); it runs `ioutgt::rdma`'s CM listener. Its accepted queues go to the
same admin/IO threads.

## 3. Package and module map, cross-module call flow

Two packages: the protocol-neutral library crate `ioutgt` (`ioutgt/`)
and the NVMe package `ioutgt-nvme` (`ioutgt-nvme/`), which depends on
it. Inside `ioutgt`, nine modules form a strict DAG; each imports only
rows below it (exact edges in the table). The DAG used to be the crate
graph; `ioutgt/tests/layering.rs` now checks it: a `crate::<sibling>`
path outside a module's allowed set fails the test, as does any
external-crate path in `engine`. Visibility keeps the old crate-private
surface private: every former `pub(crate)` is `pub(in crate::<module>)`
(the reactor's `Reactor::current`, `submit_op`, slab and `Op` types are
reachable only inside `uring`), and `pub(crate)` marks only the few items
one module provides to a sibling (the fixed-buffer and stats accessors
`queue`, `backend` and `harness` use). `control`, `harness` and `rdma`
are cargo features of `ioutgt`, all on by default; `rdma` links the
system rdma-core and needs libclang to build. `ioutgt-nvme` depends on
`ioutgt` with default features off and turns `ioutgt/rdma` on only from
its own `rdma` feature, so its `--no-default-features` (TCP-only) build
needs neither.

**Module map — the dependency DAG** (`ioutgt::*` boxes are modules of
the `ioutgt` crate; `ioutgt-nvme…` boxes are the NVMe package)

```text
transports ┌──────────────────────────────┐  ┌───────────────────────────────┐
(modules   │ ioutgt-nvme::tcp             │  │ ioutgt-nvme::rdma             │
of the     │ ICReq, PDU recv and          │  │ cmproto + NvmeAdmit, SGL,     │
ioutgt-    │ send loops                   │  │ flow, QP/CQ reap loop, --poll │
nvme       │ --transport tcp              │  │ --transport rdma (feature)    │
package)   └──────────────────────────────┘  └───────────────────────────────┘
harness    ┌─────────────────────────────────────────────────────────────────┐
           │ ioutgt::harness — TargetConfig<P>, spawn(), Route, queue-thread │
           │ pool, control loop + ctl client (generic over Transport and its │
           │ Config/Port/Event; names no NVMe type)                          │
           └─────────────────────────────────────────────────────────────────┘
config     ┌─────────────────────────────────────────────────────────────────┐
           │ ioutgt::control — protocol-neutral UDS JSON control server      │
           │ (CtlOps trait) + backend selection                              │
           └─────────────────────────────────────────────────────────────────┘
mid        ┌───────────────────┐  ┌───────────────────┐
           │ ioutgt-nvme       │  │ ioutgt::backend   │
           │ sans-IO codec:    │  │ AnyBackend:       │
           │ Sqe/Cqe, PDUs,    │  │ Null / Memory /   │
           │ CRC32C + command  │  │ File (+ blkdev)   │
           │ exec: dispatch,   │  │                   │
           │ admin/IO, CC/CSTS │  │                   │
           │ model: Subsys/Ns, │  │                   │
           │ Registry          │  │                   │
           └───────────────────┘  └───────────────────┘
shared     ┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐
           │ ioutgt::queue     │  │ ioutgt::stream    │  │ ioutgt::rdma      │
           │ Queue: install,   │  │ StreamSender:     │  │ (feature rdma)    │
           │ slot tasks,       │  │ gather/ZC send    │  │ CM channel, CM    │
           │ drain-or-leak     │  │ StreamReader:     │  │ listener<CmAdmit> │
           │ teardown          │  │ buffered recv     │  │ CQ reap, WR/stats │
           └───────────────────┘  └───────────────────┘  └───────────────────┘
leaves     ┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐
           │ ioutgt::engine    │  │ ioutgt::uring     │  │ ioutgt::cpus      │
           │ slotq engine,     │  │ io_uring reactor, │  │ spread_cpus:      │
           │ BufPool, permits, │  │ op futures,       │  │ NUMA / cluster /  │
           │ Backend trait,    │  │ mailbox,          │  │ SMT grouping      │
           │ QueueCore<C>      │  │ QueueRuntime,     │  │                   │
           │ (no protocol)     │  │ sendbatch         │  │                   │
           └───────────────────┘  └───────────────────┘  └───────────────────┘
```

| Package / module | Role | May import |
|------------------|------|------------|
| [`ioutgt-nvme`](../ioutgt-nvme) | the NVMe package: sans-IO codec + NVMe command execution; target model (`subsystem`, `registry`, `event`); the NVMe side of the harness (`config`: `NvmeConfig` + nvmetcli loader `nvmet`; `target`: port model `NvmePort`, control ops, qid routing; `client`: `list`/`stat` renderers); the `tcp` and `rdma` (default feature) transport modules, and the one `ioutgt-nvme` binary (`--transport tcp\|rdma`) | `ioutgt` (every module) |
| [`ioutgt::harness`](../ioutgt/src/harness) | protocol-neutral `spawn()`, `TargetConfig<P>`, `Transport` trait + `Route`, queue-thread pool, control loop, `fork_per_port`, `ctl` client (feature `harness`) | engine, uring, cpus, control |
| [`ioutgt::control`](../ioutgt/src/control) | protocol-neutral UDS JSON control server (`server`: `CtlOps`, `GET_STATS`) + `BackendConfig` (feature `control`) | engine, backend, cpus |
| [`ioutgt::backend`](../ioutgt/src/backend) | storage backends (`AnyBackend`) | engine, uring |
| [`ioutgt::queue`](../ioutgt/src/queue) | queue lifetime `Queue<C, W>`: install + pool-arena registration, one task per slot, drain-or-leak teardown | engine, uring |
| [`ioutgt::stream`](../ioutgt/src/stream) | gather/ZC send `StreamSender`, buffered recv `StreamReader` | engine, uring |
| [`ioutgt::rdma`](../ioutgt/src/rdma) | RDMA verbs / RDMA-CM layer: `cm` (CM channel, identifiers), `listener` (`RdmaListener<A: CmAdmit>`), `cq` (reactor-driven CQ reaping), `wr` (wr_id encoding, WR posting), `stats` (WR counters); `verbs` loopback scaffolding under `test-helpers` (feature `rdma`) | engine, uring |
| [`ioutgt::engine`](../ioutgt/src/engine) | `slotq`, `BufPool`, `ConnPermit`, `Backend` trait, limits | — (no external crate either) |
| [`ioutgt::uring`](../ioutgt/src/uring) | reactor, op futures, mailbox, `sendbatch` | — |
| [`ioutgt::cpus`](../ioutgt/src/cpus) | locality-aware even CPU grouping | — |

- `ioutgt::engine` (protocol-neutral engine) and
  `ioutgt::uring` (pure IO, no protocol) are opposite on purpose. The
  structural model (subsystems, namespaces, registry, `CtrlEvent`) lives
  in `ioutgt-nvme` (`subsystem`, `registry`, `event`): the harness
  reaches protocol state only through its `Transport`'s associated
  types (`Config`, `Port`, `Event`), and control only through `CtlOps`.
- `ioutgt::queue` and `ioutgt::stream` hold what the transports share and
  know no protocol either: `Queue<C, W>` is generic over the command and
  send-work types, and `StreamSender` is driven by transport closures.
- `ioutgt::rdma` is the verbs/CM layer under NVMe/RDMA, protocol-neutral
  the same way: CM private data moves as opaque bytes, and the CM
  listener is generic over a `CmAdmit` rule that parses a connect
  request's private data into the protocol's request (or returns the
  reject private data). The `nvme_rdma_cm_*` formats and the NVMe rule
  (`NvmeAdmit`) stay in `ioutgt-nvme::rdma` (`cmproto`, `admit`).
- `ioutgt-nvme` codec modules (`spec`, `pdu`, `identify`, `fabrics`,
  `status`, `digest`) are **sans-IO**: bytes ↔ structs, no sockets, no
  async. They share a package with the transports, so no crate boundary
  enforces this; `ioutgt-nvme/tests/layering.rs` scans them for IO and
  transport imports (`tokio`, `ioutgt::uring`, `ioutgt::stream`, …)
  instead. `dispatch`, `admin`, `io`, `fabrics_exec`, `controller` run
  commands; `liveness` decides keep-alive, TBKAS and when an IO queue
  follows its controller down (it returns a verdict; the transport
  closes the queue).
- `spread_cpus` is pure (takes a `CpuTopology`); only
  `CpuTopology::from_sysfs()` reads sysfs.

### 3.1 Assembly: what the harness `spawn()` wires up

`main()` parses flags (and optional `--config`) into an
`ioutgt_nvme::TargetConfig` (`ioutgt::harness::TargetConfig<NvmeConfig>`:
engine knobs plus `proto: NvmeConfig`), then calls `spawn_target()`
([`tcp/mod.rs`](../ioutgt-nvme/src/tcp/mod.rs)): a `--send-zc` kernel
probe plus `ioutgt::harness::spawn::<TcpTransport>()`.
`rdma::spawn_target()` ([`rdma/mod.rs`](../ioutgt-nvme/src/rdma/mod.rs))
passes `RdmaTransport` through the same `Transport` trait. Both set
`Config = NvmeConfig`, `Port = NvmePort`, `Event = CtrlEvent`,
`OWNER_KEY = "cntlid"`, and delegate `build_port`/`ctl_ops` to
[`target.rs`](../ioutgt-nvme/src/target.rs).

```text
spawn::<T>() → thread "ioutgt-control" → control_loop::<T>():
  T::bind(); T::build_port()     NVMe: port model + Registry::new(cntlid range)
  spawn_control_api()            CtlState { T::ctl_ops(port, notify, groups), stats }
  loop select!
   ├─ T::accept() → handle_accept():
   │    ensure_pool_up()        build admin + N IO threads if down
   │    active += 1             reject past MAX_CONNECTIONS (256)
   │    spawn T::handshake(raw, cfg, port, ConnPermit) → (Route, conn)
   │    Admin → admin mailbox   Io(n) → io[n % N]   Any → io[next++ % N]
   └─ idle.tick() → teardown the pool after the grace window

queue thread: QueueRuntime (own ring), loop mailbox.recv():
  Conn      → spawn_local(T::run_queue(conn, on_ctx))
  Stats     → snapshot own counters (owner id under T::OWNER_KEY), reply
  Event     → offer a T::Event (NVMe: CtrlEvent) to live admin connections
              (admin thread); each filters at delivery (NsChanged: only the
              edited subsystem)
  Shutdown  → return (ring drops)
```

`next`, the `Route::Any` cursor, is a `Cell` owned by the control loop and
shared by `Rc` with the handshake tasks (all `spawn_local` on the control
thread). NVMe never returns `Any`: `target::route_of` maps qid 0 →
`Admin`, qid n → `Io(n - 1)`.

**Lazy pool, idle teardown.** `senders: Mutex<Option<PoolSenders>>`
says whether the pool is up (`None` = down). It is control-plane only.

```text
      first accept (or first after teardown): ensure_pool_up()
  None ──────────────────────────────────────────────────► Some(pool)
   ▲                                                          │
   └── active == 0 for the grace window: teardown_pool() ◄────┘
```

- Grace window: 30 s (`--idle-teardown-secs`, `0` = never). Longer than
  a host reconnect (~10 s).
- `active` counts connections; `ConnPermit` decrements it on close.
- A **leaked connection** (its teardown ran out of budget, its send task
  panicked, or its connection future was dropped mid-flight; see §5.1
  step 6) never returns its permit: it keeps its slot against
  `MAX_CONNECTIONS` until the process restarts, so enough leaks refuse
  new hosts. Each transport counts its leaks once, process-wide
  (`ioutgt::engine::permit::leaked_connections`); `GET_STATS` reports the
  count as `leaked_connections` (never cleared), `stat` prints it when
  nonzero, and the connection-limit warning includes it.
- Startup handshake: each queue thread builds its ring on its own
  thread and reports ready (or the init error) over a channel before
  `ensure_pool_up` moves on. The pool is published all-or-nothing: if any
  thread fails to start, the rest are told to shut down, the pool stays
  `None`, and the next accept retries.
- Dead threads: `Mailbox` marks itself closed on drop (under the queue
  lock) and drops anything still queued; `MailboxSender::send` then
  returns the message. A connection routed to a dead thread is closed at
  once (socket closed or cm_id destroyed, `ConnPermit` released) instead
  of hanging, and a stats request to it fails fast ("thread
  unresponsive"). A thread that dies after startup is not respawned;
  the pool is rebuilt only after an idle teardown (no connections for
  the idle grace, 30 s by default). While any connection stays up (or
  with `--idle-teardown-secs 0`), connections routed to the dead thread
  keep being refused with a logged close, and `GET_STATS` reports the
  thread as unresponsive.
- While down: a stats query returns zeros (never blocks); a protocol
  event (e.g. an NVMe namespace change) is a no-op (the edit is already
  in the port model).

### 3.2 Queue thread: the per-connection task set

Each transport's `run_queue()` installs an `ioutgt::queue::Queue<C, W>`:
the `QueueCore<C>` slot engine (core), the transport's send list, the
pool arena's io_uring fixed-buffer registration, and one task per slot.
The transport reaches the engine and the send list through its own type
(`NvmeTcpQueue` / `RdmaQueue`) and runs the rest: a recv loop and a send
task (TCP), or one reap loop that does both (RDMA). The tasks never call
each other; they meet only in the queue:

```text
 recv loop ── claim_tag / await_tag, submit ──►┐
 slot tasks × sqsize (ioutgt::queue)           │ QueueCore<C>
   await_command → exec: dispatch::execute     │ + send list
   → begin_respond → push work ───────────────►│
 send loop ◄────────── drain send list ────────┘
   ship batch → release_tag once kernel/NIC is done with slot memory
 liveness tick, every liveness_interval (TCP: a timer task; RDMA: the
   reap loop's backstop) → ctx.liveness_tick(take_activity()) → close
   the queue unless Alive
```

| Seam | What crosses it |
|------|-----------------|
| harness → transport | `T::build_port` (once per bind), `T::ctl_ops`, `T::handshake → (Route, Conn)`, `T::run_queue(conn, on_ctx)` (`on_ctx` registers per-connection stats and the admin connection's event link) |
| transport → uring | op futures, mailbox |
| transport → core | `QueueCore<Sqe>` / `SlotArray` API; send work type (`SendWork`) is transport-owned |
| transport → queue | `Queue::install`, `start(exec)`, `spawn_sender` (TCP), `shutdown(unwedge, R)`, where `unwedge` is called with `Unwedge::Signal`, then `Unwedge::Abort` if the sender is stuck; `R` is the transport's resources (socket or verbs side, plus its `ConnPermit`) |
| tcp → stream | `StreamSender` / `StreamReader`, driven by transport closures |
| nvme → backend | `Backend` trait behind `Arc<Namespace>` |
| control → protocol | `CtlOps::handle` / `stats_extra` (NVMe: `NvmeCtl` → `Registry`, `Subsystem` add/remove); `GET_STATS` via harness `StatsSource` closures over the mailboxes |
| transport → nvme | `dispatch::execute` + codec types; the codec does no IO, the reactor never sees a PDU |

## 4. Reactor: io_uring under Tokio current-thread

Each queue thread runs a `QueueRuntime`: Tokio current-thread +
`LocalSet`, **no** Tokio IO driver or timer, and a thread-local reactor
that owns the ring.

| Topic | As built |
|-------|----------|
| Ring | `SINGLE_ISSUER \| DEFER_TASKRUN \| CQSIZE`; default SQ 256, CQ 1024 (multishot headroom) |
| Op lifecycle | first poll claims a slab entry (`user_data` = key), queues the SQE (no syscall), stores the waker. A reaped CQE stores `(res, flags)` and wakes |
| Parking | no `io_uring_enter` while tasks run. When idle, `on_thread_park` reaps, runs transport park-probes (RDMA CQ drain), then `submit_and_wait(1)` with a 1 s safety timeout. One syscall per idle→busy transition, none while saturated |
| Poll mode | `--poll` (RDMA): the park hook spins with non-blocking `GETEVENTS` enters |
| Timers | `IORING_OP_TIMEOUT` futures; one wait primitive. The control thread uses Tokio time |
| Cancellation | the **slab entry**, not the future, owns kernel-visible memory. A dropped future marks its entry orphaned; the reactor sends a best-effort `ASYNC_CANCEL` and frees the entry only on the terminal CQE. Gate: `ioutgt/tests/uring_drop_stress.rs` |

Rejected: **tokio-uring** (no multishot recv, provided-buffer rings or
`SEND_ZC` notification control; owned buffers fight preallocated slots;
maintenance mode) and a **custom executor** (Tokio's scheduler is cheap
and proven; only the wait primitive needed replacing).

## 5. Transports

| Transport | Summary |
|-----------|---------|
| NVMe/TCP ([`nvme-tcp.md`](nvme-tcp.md)) | nvmet-style PDU phase machine; in-capsule ≤ 16 KiB, single-R2T writes; CRC32C digests; gather send, opt-in `--send-zc`; opt-in recv ring `--recv-buf-mb` |
| NVMe/RDMA ([`nvme-rdma.md`](nvme-rdma.md)) | keyed SGLs (target posts RDMA READ/WRITE); in-capsule ≤ 4 KiB; CM thread; batched WR doorbells; adaptive `--poll` |

## 5.1 Transport contract

A transport plugs into the harness as an `ioutgt::harness::Transport`.
Besides the connection hooks (`bind`, `accept`, `handshake`,
`run_queue`), it names its protocol's state, so the harness itself
stays protocol-neutral: `Config` (carried in `TargetConfig::proto`),
`Port` (built once per bind by `build_port`, shared by every
connection), `Event` (control thread → admin thread, offered to each
admin connection's `CtrlLink`), `ctl_ops` (the protocol's `CtlOps`), and
`OWNER_KEY` (the `GET_STATS` per-queue key for `QueueStats::owner`;
NVMe: `"cntlid"`). The two NVMe transports share all of these through
`ioutgt-nvme`'s `config` and `target` modules.

A transport supplies six pieces (authoritative statement):

1. **Setup** (control thread): handshake far enough to learn the
   routing key, then return a `Route`; the harness mails the
   connection: `Admin` to the admin thread, `Io(n)` to IO thread
   `n % N`, `Any` to the next IO thread round-robin. NVMe/TCP reads
   qid from the first Connect capsule; NVMe/RDMA from the CM
   CONNECT_REQUEST private data. Both route by `target::route_of`:
   qid 0 → `Admin`, qid n → `Io(n - 1)`. NBD has no qid and would
   return `Any`. Admission uses `ConnPermit`.
2. **Install** (queue thread): create `SlotArray<C>` + `SendList<W>`
   and the protocol context; spawn one task per slot. All slot and
   buffer memory is allocated here, once, on the owning thread
   (first-touch NUMA locality). `ioutgt::queue` provides this:
   `Queue::install` allocates both and registers the pool arena as an
   io_uring fixed buffer, the transport builds its context, and
   `Queue::start(exec)` spawns the slot tasks.
3. **Recv path**: get a tag. Exhaustion is **backpressure, not an
   error**: a correct host at full depth may send command N+1 before our
   send completion frees tag N (nvmet avoids running dry by allocating
   2 × sqsize commands; it does not wait). Intake
   that may block parks in `await_tag` (TCP, NBD); intake that must not
   uses `claim_tag` and parks the command (RDMA `parked`). Then fill the
   slot and `submit`. `submit` also marks the queue's activity (one
   `Cell` store, no atomics); the queue's liveness tick reads it once per
   tick with `take_activity` (§6), so every submit path, Connect
   included, counts as traffic. A per-command error calls `respond_receiving` and
   pushes an error item; a protocol violation terminates (C2HTermReq /
   close). Never a panic or silent drop.
4. **Slot task**: `await_command` → dispatch → `begin_respond` → push
   `W`. `ioutgt::queue` runs this loop; the transport supplies `exec`
   (dispatch, then build `W`). Only the slot task calls `begin_respond`;
   it decrements the `executing` counter that gates teardown.
   `begin_respond` and `respond_receiving` return `bool`: on `false`
   (refused) the caller pushes no send work.
   Every transition is state-checked in release builds too: an illegal
   one (double `release_tag`, `begin_respond` outside `Executing`, ...)
   is **refused** (no state or counter change; a refused `claim_tag` has
   already popped the tag, unreachable today since freelisted tags are
   always `Free`) and poisons the
   array (`SlotArray::violation`, first one sticky; `await_tag` returns
   `None`). Each transport notices it and closes the connection with an
   `error!` log (no C2HTermReq: the host did nothing wrong): TCP once
   per loop iteration, RDMA at the next event, since its `CommandFlow`
   refuses every call once the queue is poisoned and checks once per CQ
   poll. RDMA also poisons on a response or write-data READ completion
   with nothing in flight rather than releasing or resubmitting a slot.
5. **Send path**: drain and ship, then **`release_tag` only when the
   kernel or NIC no longer reads slot memory**: at the send CQE (copy),
   the ZC notification (`SENDMSG_ZC`), or the SEND completion (RDMA).
   This is the memory-safety line.
6. **Teardown**: stop intake (`ctx.close()`; on an admin queue this also
   marks the controller gone, so its IO queues close on their next
   liveness tick) → close the buffer pool (a read parked on a full pool
   fails with `ABORT_QUEUE`: the pages it waits for belong to responses
   that only the send path frees, and that path is dead or about to be
   aborted) → wait for `executing` = 0
   → `SendList::close` + unwedge (TCP shuts the socket down) → join the
   send task (drain work and ZC notifications; if it is still running
   after a tenth of the budget, unwedge again: TCP aborts the
   connection, which purges unacked zero-copy data) → free. Each wait has a time budget; if a
   backend or send never finishes, leak rather than use-after-free. The
   transport stops intake; `Queue::shutdown(unwedge, R)` (`ioutgt::queue`)
   does the rest, and frees the transport's resources `R` (TCP: socket +
   permit; RDMA: verbs resources + permit) only after a clean drain. A
   timeout or a send-task panic leaks the queue and `R` instead, and so
   does dropping a started queue without `shutdown`. Last, an admin
   queue's `ctx.retire()` takes the controller out of the registry, after
   the drain; a Connect that the drain lets run is refused (the queue is
   closing), so it cannot create a controller this would miss. A
   connection future dropped before that (panic, cancellation) still
   marks the controller gone through the `abandon_on_drop` guard, and
   removes it if the registry lock is free.

The §1/§2 invariants hold for every transport: no steady-state
allocation, locks or atomic RMW on the IO path; mailbox-only entry;
sans-IO codec; reactor cancellation safety.

### 5.1.1 NBD on the refactored base

NBD (`ioutgt-nbd`, not built) needs no NVMe code: `C = NbdCmd` (flags,
type, cookie, offset, length), `W = NbdReply` (cookie, error, data_len).
The cookie is stored in the slot and echoed (no lookup map). Depth is
server-chosen, so `await_tag` parks the recv loop. Write payload
follows the 28-byte request header (no R2T); large tails use
`StreamReader`'s direct-to-slot path. Reads use `GatherBatch` with a
16-byte reply header. Setup is fixed-newstyle negotiation on the
control thread. The smallest working frontend of this shape is the
test-only "blk" protocol in `ioutgt/tests/blk_common/` (a `Route::Any`
TCP transport, a `Queue<BlkReq, BlkReply>`, `StreamReader` intake,
in-order replies from owned-buffer sends, its own control op), run end to
end by `ioutgt/tests/blk_frontend.rs` with no NVMe code.

### 5.1.2 NVMe/RDMA on the refactored base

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

## 6. NVMe model (`ioutgt-nvme`)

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
[`nvmet-gap-analysis.md`](nvmet-gap-analysis.md).

| Class | Commands |
|-------|----------|
| Admin | Identify CNS 0x00–0x03; Get Features (NUM_QUEUES, KATO, async event config, VWC); Set Features (NUM_QUEUES, KATO, async event config, host ID); Keep Alive; AER; Get Log Page (error, SMART, FW slot, changed NS, discovery) |
| Fabrics | Connect; Property Get/Set (CAP, VS, CC, CSTS) |
| IO | Read, Write, Flush, Write Zeroes, DSM deallocate (ONCS); VWC always present |

## 7. Backend trait

`ioutgt::engine::Backend` (`Send + Sync`; IO methods return `impl Future`):

| Method | Purpose |
|--------|---------|
| `block_shift()`, `nr_blocks()` | probed LBA size and capacity |
| `topology()` | physical block, io_min, io_opt, discard granularity → Identify NS |
| `read`, `write` | one buffer |
| `read_segs`, `write_segs` (`unsafe fn`: caller guarantees buffer validity until completion or teardown quiesce) | vectored over pool segments; `buf_index` selects `_FIXED` ops. Default: one op per segment |
| `flush`, `discard`, `write_zeroes` | as named |

Backends (`AnyBackend`): `Null`, `Memory` (tests), `File` (regular
files and block devices, one implementation). All disk ops run on the
owning queue thread's ring. `File` details:

| Topic | As built |
|-------|----------|
| IO | `READV`/`WRITEV` (`_FIXED` for registered-pool leases), one iovec per segment |
| Direct IO | one fd opened `O_DIRECT`, decided at open. Recv ring off: kept whenever the open succeeds. Ring on: only if `STATX_DIOALIGN` memory alignment ≤ 4 B (ring payloads are 4-byte aligned) |
| Fallback | buffered + `RWF_DONTCACHE`, then plain buffered (tmpfs, pre-6.14) |
| LBA size | bdev `BLKSSZGET`; file `STATX_DIOALIGN` offset alignment, else `st_blksize` ≤ 4 KiB; floor 512 B |
| Topology | bdev `BLKPBSZGET`/`BLKIOMIN`/`BLKIOOPT` + sysfs discard granularity (like `nvmet_bdev_set_limits`) |
| Flush / Discard / Write Zeroes | `FSYNC` / punch-hole (file), `BLOCK_URING_CMD_DISCARD` (bdev) / `FALLOCATE` zero-range chain |

No IOPOLL: a polled ring cannot carry socket ops (a second IOPOLL ring
is on the roadmap).

## 8. Buffer strategy

| Concern | As built |
|---------|----------|
| Slot buffers | per-queue `BufPool` ([`pool.rs`](../ioutgt/src/engine/pool.rs)): one arena (8 MiB default, `--queue-buf-mb`, 4 KiB pages), coalescing allocator; one contiguous run if it fits, else ≤ `MAX_SEGS` (32) runs. A command leases exactly its size until `release_tag`. Smaller than depth × MDTS on purpose. Registered as an io_uring fixed buffer (and an MR on RDMA) |
| Lease calls | IO reads `lease_await` (parks; refused once teardown closes the pool); write payloads and admin data `lease_or_owned` (heap fallback, never blocks the recv loop); RDMA `try_lease` (command parks) |
| Recv (TCP) | RECV into a 64 KiB scratch, copy into the slot; H2C tails ≥ 16 KiB (`H2C_DIRECT_MIN`) go **straight to the slot** (`recvmsg` + `MSG_WAITALL`). Opt-in `--recv-buf-mb`: per-connection provided-buffer ring + multishot recv |
| Send (TCP) | one gather `SENDMSG` per batch; opt-in `--send-zc` (`SENDMSG_ZC`, size-gated, copy fallback) |
| RDMA | target-posted READ/WRITE on the registered arena; in-capsule ≤ 4 KiB |
| Deferred | RECV_ZC (zcrx; needs NIC header-data split), bundles, IOPOLL ring |

MDTS is 128 KiB (`MDTS_BYTES`). The admin pool is sized so its leases
never block.

## 9. Control plane and configuration

**Control socket**: Unix socket, newline-delimited JSON, default
`$XDG_RUNTIME_DIR/ioutgt.sock` (else `/tmp/ioutgt.sock`),
`--control-socket` to override. Client: `<bin> ctl '<json>'`,
`<bin> list`, `<bin> stat [-i N | --clear]`.

`ioutgt::control` owns the socket and `GET_STATS` (per-thread snapshots
plus `leaked_connections`); any other op goes to the protocol's
`CtlOps::handle`, and an op it does not know is answered `bad request:
unknown op '<op>'`. The harness builds the server state from the
transport (`Transport::ctl_ops`); the NVMe ops are `ioutgt-nvme`'s `ctl`
module (`NvmeCtl`, built by `target::ctl_ops`), which also adds
`controllers`, `controller_info` and `subsystems` to the `GET_STATS`
reply. Each queue in a thread's `GET_STATS` snapshot reports its `qid`
and its owner id under the transport's `OWNER_KEY` (`cntlid` for
NVMe). The `list` and `stat` renderers are `ioutgt-nvme`'s `client`
module, built on the harness's `ctl_request`.

| Op | Effect |
|----|--------|
| `ADD_NAMESPACE`, `REMOVE_NAMESPACE` | runtime change via mailboxes + typed `CtrlEvent` AEN scoped to the edited subsystem; hosts rescan without reconnect |
| `LIST_NAMESPACE` | namespaces per subsystem |
| `LIST_CONTROLLER` | live controllers: queues, thread ids, KATO (the live value, after any Set Features), namespaces |
| `GET_STATS` | per-thread snapshot, optional `clear`; each thread reports `fixed_bufs_free` (free io_uring fixed-buffer registrations on that thread; `null` while the pool is down); top-level `leaked_connections`: connections leaked since start, each holding a connection slot until restart (not cleared) |

Stats use no shared counters. `QueueStats` (per queue) and
`ReactorStats` (enters, parks, SQEs, CQEs) are `Cell`s written only by
their thread. `GET_STATS` sends a oneshot-reply message to each mailbox
(500 ms timeout per thread); each thread snapshots, then clears if asked.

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

## 10. CPU affinity and NUMA

On by default (`pin_threads`); `--no-pin` turns it off.

- `spread_cpus` (`ioutgt::cpus`, original algorithm) splits all possible
  CPUs into even groups by NUMA / cluster / SMT. Nodes get groups by
  largest remainder of present-CPU weight; inside a node, CPUs go in
  cluster-major SMT order, present CPUs first. Same locality as managed
  IRQs (host nvme queues), not bit-identical.
- One group per IO thread; the thread pins to the group's first online
  CPU. No online CPU or no sysfs → unpinned, with a warning. `list`
  shows each group, so NIC IRQs can be steered.
- With fixed routing `(n-1) % N`, host per-CPU queues meet matching
  target cores. Memory is first-touch on the owning thread.

## 11. Testing strategy

| Layer | What |
|-------|------|
| Unit | per module; PDU codec round-trips, digest vectors, re-feed at every fragment size down to 1 byte (`ioutgt-nvme/tests/codec.rs`) |
| Fuzz | seeded decoder torture (`ioutgt-nvme/tests/decoder_fuzz.rs`) |
| Layering | module DAG of `ioutgt` and an external-crate-free `engine` (`ioutgt/tests/layering.rs`); sans-IO NVMe codec (`ioutgt-nvme/tests/layering.rs`); every `ioutgt` feature combination builds warning-free (CI) |
| Reactor | `ioutgt/tests/uring_*.rs`, incl. `uring_drop_stress.rs` |
| Integration | `ioutgt-nvme/tests/`: Rust client on the same codec, localhost; malformed frames, mid-R2T disconnect, ZC, recv ring, ACLs, multi-port, idle teardown |
| VM interop (primary) | `ioutgt-nvme/testing/run_interop.sh`: virtme-ng guest runs nvme discover/connect/id-*, fio `--verify=crc32c`, disconnect against `10.0.2.2:14420` (not 4420, often taken), digest × queue-count. See `ioutgt-nvme/testing/README.md` |
| Performance | real-wire A/B vs nvmet: `ioutgt-nvme/testing/run_fio_perf.sh` (see [`benchmark-plan.md`](benchmark-plan.md)) |

## 12. Milestones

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
| M10 | docs + nvmet benchmark | done — real-wire A/B tables in README |
| M11 | transport-abstraction refactor | done — `slotq`, generic `QueueCore<C>`, contract §5.1 |
| M12 | shared send harness | done — `StreamSender` |
| M13 | shared recv byte-source | done — `StreamReader` |
| M14 | multi-transport harness | done — `ioutgt::harness` + `Transport` trait |
| M15 | NVMe/RDMA transport | done — `sideway` verbs, `rdma-mummy-sys` CM; rxe (VM) and mlx5 interop |
| M16 | NVMe/RDMA performance | done — fixed-buffer arena, park-probe, in-capsule writes; ≥ nvmet-rdma on every single-job phase (64k +38-44%, 4k within ±3%) |
| M17 | adaptive `--poll` (RDMA) | done — busy-poll while busy (+200 µs grace); qd1 latency randread 52.6 → 43.1 µs, randwrite 39.5 → 29.4 µs, qd128 unchanged; admin exempt |

Landed after M17: nvmetcli config, one process per port, host ACLs,
TBKAS (TCP, later RDMA), volatile write cache, bdev discard / write-zeroes /
LBA size / topology, recv ring, fixed-buffer disk IO and ZC send.

## 13. Risks

| Risk | Mitigation |
|------|-----------|
| Reactor orphan / lost wakeup | `drop_stress.rs`; 1 s park backstop |
| Enable sequencing vs real hosts | nvme-cli in the VM matrix |
| R2T corruption | fragmentation torture; fio --verify; mid-R2T kill tests |
| io-uring crate gaps | feature probe (`ioutgt::uring::probe`) |
| DEFER_TASKRUN park subtleties | `examples/echo.rs` strace probe; non-`Send` handles enforce the mailbox rule |

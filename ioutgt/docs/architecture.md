# ioutgt Architecture Specification

Status: as-built spec of the protocol-neutral `ioutgt` library (engine,
reactor, queue lifetime, stream harness, backends, control plane,
queue-thread harness, RDMA verbs/CM layer). The NVMe frontend built on
it, `ioutgt-nvme` (NVMe model, NVMe/TCP and NVMe/RDMA transports, the
target's milestones), has its own spec in
[`ioutgt-nvme/docs/architecture.md`](../../ioutgt-nvme/docs/architecture.md).
Send/recv harness walkthroughs: [`stream-sender.md`](stream-sender.md),
[`stream-reader.md`](stream-reader.md). Next steps:
[`roadmap.md`](../../docs/roadmap.md).

## 1. The core idea: bounded concurrency

A queue has a fixed depth, set when its connection is set up. ioutgt
builds its scheduling on that bound (like SPDK's request tracker, in
async Rust):

| Rule | How |
|------|-----|
| Fixed slots | queue install allocates exactly `sqsize` slots (`SlotArray<C>`, `ioutgt::engine::slotq`) |
| Task per tag | one persistent task per slot loops: wait for command → dispatch → wait for backend → queue response → return tag |
| Tag = slot index | a transfer id the transport uses (on the wire, or as the low 32 bits of an RDMA wr_id, `ioutgt::rdma::wr`) is the slot index; the protocol's own request id is stored in the slot and echoed, so no id→slot map exists |
| Cheap wakeups | same-thread `Cell<Option<Waker>>`: no atomics, channels or allocation |

Steady-state IO path: **zero allocations, zero atomic RMW, zero locks**.

## 2. Process and thread model

One process serves one listening port (`ioutgt::harness::spawn`):

```text
process
├── "ioutgt-control"   Tokio current-thread: accept, handshake → Route,
│                      UDS control plane; routes Admin → admin,
│                      Io(n) → IO thread n % N, Any → round-robin
├── "ioutgt-admin"     own ring; every connection routed Admin;
│                      never pinned
└── "ioutgt-io0..N-1"  own ring, slots, buffers; pinned per §10
```

The handshake runs on the control thread because the routing key (a
queue id, for a protocol that has one) is known only after transport
setup (blind round-robin would put admin connections on IO threads), and
handshake traffic is low-rate. The finished connection becomes a
transport `Conn`, which is mailed to its queue thread. That thread owns
it until it closes.

**Mailbox rule.** The only way into a queue thread is its mailbox
(`ioutgt::uring::mailbox`): a mutex-protected queue plus an eventfd
doorbell. The queue thread keeps a read armed on the eventfd in its
ring, so a doorbell wakes it even inside `io_uring_enter`. Queue-thread
handles are not `Send`; only the mailbox sender crosses threads.

A transport may add threads of its own. An RDMA transport runs
`ioutgt::rdma`'s CM listener on a thread with its own reactor (the
`rdma_cm` event channel's fd parks on io_uring `POLL_ADD`, which plain
Tokio cannot do); its accepted connections go to the same admin/IO
threads.

### 2.1 Assembly: what the harness `spawn()` wires up

A frontend builds a `TargetConfig<P>` (engine knobs plus the protocol's
own `proto: P`) and calls `ioutgt::harness::spawn::<T>()` with its
`Transport` `T`, which names the protocol's `Config`, per-bind `Port`,
admin-thread `Event`, control ops and `OWNER_KEY` (§5).

```text
spawn::<T>() → thread "ioutgt-control" → control_loop::<T>():
  T::bind(); T::build_port()     the protocol's port state, once per bind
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
  Event     → offer a T::Event to live admin connections (admin thread);
              each filters at delivery
  Shutdown  → return (ring drops)
```

`next`, the `Route::Any` cursor, is a `Cell` owned by the control loop and
shared by `Rc` with the handshake tasks (all `spawn_local` on the control
thread). The `blk` test frontend (`ioutgt/tests/blk_common/`) routes
every connection `Any`.

**Lazy pool, idle teardown.** `senders: Mutex<Option<PoolSenders>>`
says whether the pool is up (`None` = down). It is control-plane only.

```text
      first accept (or first after teardown): ensure_pool_up()
  None ──────────────────────────────────────────────────► Some(pool)
   ▲                                                          │
   └── active == 0 for the grace window: teardown_pool() ◄────┘
```

- Grace window: `TargetConfig::idle_teardown` (`None` = never; a
  frontend sets its default, 30 s for `ioutgt-nvme`, longer than a host
  reconnect).
- `active` counts connections; `ConnPermit` decrements it on close.
- A **leaked connection** (its teardown ran out of budget, its send task
  panicked, or its connection future was dropped mid-flight; see §5
  step 6) never returns its permit: it keeps its slot against
  `MAX_CONNECTIONS` until the process restarts, so enough leaks refuse
  new hosts. Each transport counts its leaks once, process-wide
  (`ioutgt::engine::permit::leaked_connections`); `GET_STATS` reports the
  count as `leaked_connections` (never cleared), and the
  connection-limit warning includes it.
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
  the idle grace). While any connection stays up (or with idle teardown
  off), connections routed to the dead thread keep being refused with a
  logged close, and `GET_STATS` reports the thread as unresponsive.
- While down: a stats query returns zeros (never blocks); a protocol
  event is a no-op (the change is already in the port state).

## 3. Module map, cross-module call flow

`ioutgt` is one crate. Its nine modules form a strict DAG; each imports
only rows below it (exact edges in the table). The DAG used to be the
crate graph; `ioutgt/tests/layering.rs` now checks it: a
`crate::<sibling>` path outside a module's allowed set fails the test,
as does any external-crate path in `engine`. Visibility keeps the old
crate-private surface private: every former `pub(crate)` is
`pub(in crate::<module>)` (the reactor's `Reactor::current`,
`submit_op`, slab and `Op` types are reachable only inside `uring`), and
`pub(crate)` marks only the few items one module provides to a sibling
(the fixed-buffer and stats accessors `queue`, `backend` and `harness`
use). `control`, `harness` and `rdma` are cargo features, all on by
default; `rdma` links the system rdma-core and needs libclang to build.
A frontend that wants no rdma-core takes `ioutgt` with
`default-features = false` (`ioutgt-nvme` does, and turns `ioutgt/rdma`
on only from its own `rdma` feature).

**Module map — the dependency DAG** (`ioutgt::*` boxes are modules of
this crate; the frontends are other packages or tests)

```text
frontends  ┌──────────────────────────────┐  ┌───────────────────────────────┐
(above the │ ioutgt-nvme (own package,    │  │ blk (tests/blk_common, test   │
library)   │ own spec): TCP and RDMA      │  │ only): Route::Any TCP, one    │
           │ transports on this library   │  │ Queue<BlkReq, BlkReply>       │
           └──────────────────────────────┘  └───────────────────────────────┘
harness    ┌─────────────────────────────────────────────────────────────────┐
           │ ioutgt::harness — TargetConfig<P>, spawn(), Route, queue-thread │
           │ pool, control loop + ctl client (generic over Transport and its │
           │ Config/Port/Event; names no protocol type)                      │
           └─────────────────────────────────────────────────────────────────┘
config     ┌─────────────────────────────────────────────────────────────────┐
           │ ioutgt::control — protocol-neutral UDS JSON control server      │
           │ (CtlOps trait) + backend selection                              │
           └─────────────────────────────────────────────────────────────────┘
mid        ┌───────────────────┐
           │ ioutgt::backend   │
           │ AnyBackend:       │
           │ Null / Memory /   │
           │ File (+ blkdev)   │
           └───────────────────┘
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

| Module | Role | May import |
|--------|------|------------|
| [`harness`](../src/harness) | protocol-neutral `spawn()`, `TargetConfig<P>`, `Transport` trait + `Route`, queue-thread pool, control loop, `fork_per_port`, `ctl` client (feature `harness`) | engine, uring, cpus, control |
| [`control`](../src/control) | protocol-neutral UDS JSON control server (`server`: `CtlOps`, `GET_STATS`) + `BackendConfig` (feature `control`) | engine, backend, cpus |
| [`backend`](../src/backend) | storage backends (`AnyBackend`) | engine, uring |
| [`queue`](../src/queue) | queue lifetime `Queue<C, W>`: install + pool-arena registration, one task per slot, drain-or-leak teardown | engine, uring |
| [`stream`](../src/stream) | gather/ZC send `StreamSender`, buffered recv `StreamReader` | engine, uring |
| [`rdma`](../src/rdma) | RDMA verbs / RDMA-CM layer: `cm` (CM channel, identifiers), `listener` (`RdmaListener<A: CmAdmit>`), `cq` (reactor-driven CQ reaping), `wr` (wr_id encoding, WR posting), `stats` (WR counters); `verbs` loopback scaffolding under `test-helpers` (feature `rdma`; §6) | engine, uring |
| [`engine`](../src/engine) | `slotq`, `BufPool`, `ConnPermit`, `Backend` trait, limits | — (no external crate either) |
| [`uring`](../src/uring) | reactor, op futures, mailbox, `sendbatch` | — |
| [`cpus`](../src/cpus) | locality-aware even CPU grouping | — |

- `ioutgt::engine` (protocol-neutral engine) and
  `ioutgt::uring` (pure IO, no protocol) are opposite on purpose. A
  protocol's structural model (its subsystems, namespaces, sessions)
  lives in its frontend: the harness reaches protocol state only through
  its `Transport`'s associated types (`Config`, `Port`, `Event`), and
  control only through `CtlOps`.
- `ioutgt::queue` and `ioutgt::stream` hold what the transports share and
  know no protocol either: `Queue<C, W>` is generic over the command and
  send-work types, and `StreamSender` is driven by transport closures.
- `ioutgt::rdma` is protocol-neutral the same way: CM private data moves
  as opaque bytes, and the CM listener is generic over a `CmAdmit` rule
  that parses a connect request's private data into the protocol's
  request (or returns the reject private data). The protocol's
  private-data formats and its rule live in the frontend.
- `spread_cpus` is pure (takes a `CpuTopology`); only
  `CpuTopology::from_sysfs()` reads sysfs.

### 3.1 Queue thread: the per-connection task set

Each transport's `run_queue()` installs an `ioutgt::queue::Queue<C, W>`:
the `QueueCore<C>` slot engine, the transport's send list, the pool
arena's io_uring fixed-buffer registration, and one task per slot. The
transport reaches the engine and the send list through its own type and
runs the rest: a recv loop and a send task (a stream transport), or one
reap loop that does both (an RDMA transport). The tasks never call each
other; they meet only in the queue:

```text
 recv loop ── claim_tag / await_tag, submit ──►┐
 slot tasks × sqsize (ioutgt::queue)           │ QueueCore<C>
   await_command → exec: protocol dispatch     │ + send list
   → begin_respond → push work ───────────────►│
 send loop ◄────────── drain send list ────────┘
   ship batch → release_tag once kernel/NIC is done with slot memory
```

| Seam | What crosses it |
|------|-----------------|
| harness → transport | `T::build_port` (once per bind), `T::ctl_ops`, `T::handshake → (Route, Conn)`, `T::run_queue(conn, on_ctx)` (`on_ctx` registers per-connection stats and the admin connection's event link) |
| transport → uring | op futures, mailbox |
| transport → engine | `QueueCore<C>` / `SlotArray` API; the send work type `W` is transport-owned |
| transport → queue | `Queue::install`, `start(exec)`, `spawn_sender` (stream transports), `shutdown(unwedge, R)`, where `unwedge` is called with `Unwedge::Signal`, then `Unwedge::Abort` if the sender is stuck; `R` is the transport's resources (socket or verbs side, plus its `ConnPermit`) |
| transport → stream | `StreamSender` / `StreamReader`, driven by transport closures |
| protocol → backend | `Backend` trait (§7) |
| control → protocol | `CtlOps::handle` / `stats_extra`; `GET_STATS` via harness `StatsSource` closures over the mailboxes |

## 4. Reactor: io_uring under Tokio current-thread

Each queue thread runs a `QueueRuntime`: Tokio current-thread +
`LocalSet`, **no** Tokio IO driver or timer, and a thread-local reactor
that owns the ring.

| Topic | As built |
|-------|----------|
| Ring | `SINGLE_ISSUER \| DEFER_TASKRUN \| CQSIZE`; default SQ 256, CQ 1024 (multishot headroom) |
| Op lifecycle | first poll claims a slab entry (`user_data` = key), queues the SQE (no syscall), stores the waker. A reaped CQE stores `(res, flags)` and wakes |
| Parking | no `io_uring_enter` while tasks run. When idle, `on_thread_park` reaps, runs transport park-probes (RDMA CQ drain), then `submit_and_wait(1)` with a 1 s safety timeout. One syscall per idle→busy transition, none while saturated |
| Poll mode | a transport can make the park hook spin with non-blocking `GETEVENTS` enters instead of sleeping (`ioutgt-nvme`'s RDMA `--poll`) |
| Timers | `IORING_OP_TIMEOUT` futures; one wait primitive. The control thread uses Tokio time |
| Cancellation | the **slab entry**, not the future, owns kernel-visible memory. A dropped future marks its entry orphaned; the reactor sends a best-effort `ASYNC_CANCEL` and frees the entry only on the terminal CQE. Gate: `ioutgt/tests/uring_drop_stress.rs` |

Rejected: **tokio-uring** (no multishot recv, provided-buffer rings or
`SEND_ZC` notification control; owned buffers fight preallocated slots;
maintenance mode) and a **custom executor** (Tokio's scheduler is cheap
and proven; only the wait primitive needed replacing).

## 5. Transport contract

A transport plugs into the harness as an `ioutgt::harness::Transport`.
Besides the connection hooks (`bind`, `accept`, `handshake`,
`run_queue`), it names its protocol's state, so the harness itself
stays protocol-neutral: `Config` (carried in `TargetConfig::proto`),
`Port` (built once per bind by `build_port`, shared by every
connection), `Event` (control thread → admin thread, offered to each
admin connection's `CtrlLink`), `ctl_ops` (the protocol's `CtlOps`), and
`OWNER_KEY` (the `GET_STATS` per-queue key for `QueueStats::owner`).

A transport supplies six pieces (authoritative statement):

1. **Setup** (control thread): handshake far enough to learn the
   routing key, then return a `Route`; the harness mails the
   connection: `Admin` to the admin thread, `Io(n)` to IO thread
   `n % N`, `Any` to the next IO thread round-robin. A protocol with
   per-connection queue ids maps them to `Admin` / `Io(n)`; one without
   (NBD, the `blk` test frontend) returns `Any`. Admission uses
   `ConnPermit`.
2. **Install** (queue thread): create `SlotArray<C>` + `SendList<W>`
   and the protocol context; spawn one task per slot. All slot and
   buffer memory is allocated here, once, on the owning thread
   (first-touch NUMA locality). `ioutgt::queue` provides this:
   `Queue::install` allocates both and registers the pool arena as an
   io_uring fixed buffer, the transport builds its context, and
   `Queue::start(exec)` spawns the slot tasks.
3. **Recv path**: get a tag. Exhaustion is **backpressure, not an
   error**: a correct host at full depth may send command N+1 before our
   send completion frees tag N. Intake that may block parks in
   `await_tag` (stream transports, NBD); intake that must not uses
   `claim_tag` and parks the command (RDMA). Then fill the slot and
   `submit`. `submit` also marks the queue's activity (one `Cell` store,
   no atomics); a protocol's liveness tick reads it once per tick with
   `take_activity`, so every submit path counts as traffic. A
   per-command error calls `respond_receiving` and pushes an error item;
   a protocol violation terminates the connection (the protocol's
   termination message, then close). Never a panic or silent drop.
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
   `error!` log (no protocol error reply: the host did nothing wrong).
5. **Send path**: drain and ship, then **`release_tag` only when the
   kernel or NIC no longer reads slot memory**: at the send CQE (copy),
   the ZC notification (`SENDMSG_ZC`), or the SEND completion (RDMA).
   This is the memory-safety line.
6. **Teardown**: stop intake (the transport closes its protocol
   context) → close the buffer pool (a read parked on a full pool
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
   does dropping a started queue without `shutdown`.

The §1/§2 invariants hold for every transport: no steady-state
allocation, locks or atomic RMW on the IO path; mailbox-only entry;
reactor cancellation safety. How `ioutgt-nvme`'s two transports fill in
each piece is in its spec.

### 5.1 NBD on the refactored base

NBD (`ioutgt-nbd`, not built) needs no `ioutgt-nvme` code: `C = NbdCmd`
(flags, type, cookie, offset, length), `W = NbdReply` (cookie, error,
data_len). The cookie is stored in the slot and echoed (no lookup map).
Depth is server-chosen, so `await_tag` parks the recv loop. Write payload
follows the 28-byte request header (no separate data solicitation);
large tails use `StreamReader`'s direct-to-slot path. Reads use
`GatherBatch` with a 16-byte reply header. Setup is fixed-newstyle
negotiation on the control thread. The smallest working frontend of this
shape is the test-only "blk" protocol in `ioutgt/tests/blk_common/` (a
`Route::Any` TCP transport, a `Queue<BlkReq, BlkReply>`, `StreamReader`
intake, in-order replies from owned-buffer sends, its own control op),
run end to end by `ioutgt/tests/blk_frontend.rs`.

## 6. RDMA verbs/CM layer (`ioutgt::rdma`, feature `rdma`)

**Why not `ibverbs-sys` / `rdma-sys`?** Neither builds on the dev
boxes: `ibverbs-sys` vendors rdma-core via cmake and needs libnl dev
packages; `rdma-sys` pins a bindgen too old for current headers.

**[`sideway`](https://github.com/RDMA-Rust/sideway)** (pinned `=0.4.3`)
links the system rdma-core via pkg-config with a current bindgen. It
covers verbs: device, PD, MR, CQ + completion channel, RC QP.

sideway's CM API cannot read CONNECT_REQUEST private data (which carries
the protocol's connect request), reply with private data, or `reject`.
So `ioutgt::rdma::cm` calls librdmacm through **`rdma-mummy-sys`**,
sideway's own FFI layer (the types unify). It also supplies the CQ-event
calls sideway does not wrap (req_notify / get_cq_event / ack). `cm`
copies sideway's names, so it can move back once sideway gains
`Event::private_data()`, `ConnectionParameter::setup_private_data`,
`Identifier::reject`, `setup_send_with_inv`, and access to an existing
`DeviceContext`.

| Raw seam | Where |
|----------|-------|
| cm_id `ibv_context` → sideway `DeviceContext` (layout-asserted transmute; reason for the exact pin) | `Identifier::get_device_context()` |
| CM QP attributes: `rdma_init_qp_attr`, applied with raw `ibv_modify_qp` | `get_qp_attr` |
| `SEND_WITH_INV` when the protocol asks for remote invalidation | `ioutgt::rdma::wr::wr_send_with_inv` |

How `ioutgt-nvme`'s NVMe/RDMA transport drives this layer (CM thread,
QP/CQ sizing, the queue pipeline) is in its `nvme-rdma.md`.

## 7. Backend trait

`ioutgt::engine::Backend` (`Send + Sync`; IO methods return `impl Future`):

| Method | Purpose |
|--------|---------|
| `block_shift()`, `nr_blocks()` | probed LBA size and capacity |
| `topology()` | physical block, io_min, io_opt, discard granularity, for the protocol to report to hosts |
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
| Topology | bdev `BLKPBSZGET`/`BLKIOMIN`/`BLKIOOPT` + sysfs discard granularity |
| Flush / Discard / Write Zeroes | `FSYNC` / punch-hole (file), `BLOCK_URING_CMD_DISCARD` (bdev) / `FALLOCATE` zero-range chain |

No IOPOLL: a polled ring cannot carry socket ops (a second IOPOLL ring
is on the roadmap).

## 8. Buffer strategy

| Concern | As built |
|---------|----------|
| Slot buffers | per-queue `BufPool` ([`pool.rs`](../src/engine/pool.rs)): one arena (`TargetConfig::queue_buf_bytes`; `DEFAULT_POOL_MB` = 8 MiB; 4 KiB pages), coalescing allocator; one contiguous run if it fits, else ≤ `MAX_SEGS` (32) runs. A command leases exactly its size, at most `MAX_TRANSFER_BYTES` (128 KiB), until `release_tag`. Smaller than depth × that maximum on purpose. Registered as an io_uring fixed buffer (and an MR on RDMA) |
| Lease calls | `lease_await` parks until pages free (refused once teardown closes the pool); `lease_or_owned` falls back to a heap buffer and never blocks the recv loop; `try_lease` never waits (the caller parks the command) |
| Recv / send | the stream harness: [`stream-reader.md`](stream-reader.md) (scratch recv, direct-to-slot tails, provided-buffer ring) and [`stream-sender.md`](stream-sender.md) (gather `SENDMSG`, `SENDMSG_ZC`) |
| Deferred | RECV_ZC (zcrx; needs NIC header-data split), bundles, IOPOLL ring |

Which lease call each command class uses is the frontend's choice
(`ioutgt-nvme`: its spec, §6).

## 9. Control plane

**Control socket**: Unix socket, newline-delimited JSON, at
`TargetConfig::control_socket` (owner-only, mode 0600; a live socket
already at the path is refused). Client: `ioutgt::harness::ctl_request`
sends one request line and returns the reply; a frontend's binary wraps
it in its own subcommands.

`ioutgt::control` owns the socket and `GET_STATS` (per-thread snapshots
plus `leaked_connections`); any other op goes to the protocol's
`CtlOps::handle`, and an op it does not know is answered `bad request:
unknown op '<op>'`. The harness builds the server state from the
transport (`Transport::ctl_ops`); `CtlOps::stats_extra` lets the
protocol add its own top-level fields to the `GET_STATS` reply. Each
queue in a thread's `GET_STATS` snapshot reports its queue id (`qid`)
and its owner id under the transport's `OWNER_KEY`.

| Op | Effect |
|----|--------|
| `GET_STATS` | per-thread snapshot, optional `clear`; each thread reports `fixed_bufs_free` (free io_uring fixed-buffer registrations on that thread; `null` while the pool is down); top-level `leaked_connections`: connections leaked since start, each holding a connection slot until restart (not cleared) |
| anything else | the protocol's `CtlOps::handle` |

Stats use no shared counters. `QueueStats` (per queue) and
`ReactorStats` (enters, parks, SQEs, CQEs) are `Cell`s written only by
their thread. `GET_STATS` sends a oneshot-reply message to each mailbox
(500 ms timeout per thread); each thread snapshots, then clears if asked.

**Several ports**: `ioutgt::harness::fork_per_port` forks one process per
port before any thread exists (fork is only safe single-threaded; it
errors otherwise); each child dies with its parent (`PDEATHSIG`).

## 10. CPU affinity and NUMA

`TargetConfig::pin_threads` (`ioutgt-nvme`: on by default, `--no-pin`
turns it off).

- `spread_cpus` (`ioutgt::cpus`, original algorithm) splits all possible
  CPUs into even groups by NUMA / cluster / SMT. Nodes get groups by
  largest remainder of present-CPU weight; inside a node, CPUs go in
  cluster-major SMT order, present CPUs first. Same locality as the
  kernel's managed-IRQ spreading (a host driver's per-CPU queues), not
  bit-identical.
- One group per IO thread; the thread pins to the group's first online
  CPU. No online CPU or no sysfs → unpinned, with a warning. Each IO
  thread's group reaches the protocol's control ops
  (`Transport::ctl_ops`, as a kernel cpulist), so a frontend can show
  it and NIC IRQs can be steered.
- With a fixed `Route::Io(n)` mapping, a host's per-CPU queues meet
  matching target cores. Memory is first-touch on the owning thread.

## 11. Testing strategy

| Layer | What |
|-------|------|
| Unit | per module (`cargo test -p ioutgt`) |
| Layering | module DAG and an external-crate-free `engine` (`ioutgt/tests/layering.rs`); every feature combination builds warning-free (CI) |
| Reactor | `ioutgt/tests/uring_*.rs`, incl. `uring_drop_stress.rs` |
| Queue / stream | `ioutgt/tests/queue_lifecycle.rs` (drain-or-leak teardown), `ioutgt/tests/stream_reader.rs`, `ioutgt/tests/backend_file_backend.rs` |
| Frontend | `ioutgt/tests/blk_frontend.rs`: the `blk` test protocol end to end over the harness, queue and control plane, with no NVMe code |
| RDMA | `rxe_` loopback tests in the lib harness (verbs loopback, CQ reaping), run inside a VM by `ioutgt-nvme/testing/run_rdma_loopback.sh` |

The library has no VM suite of its own yet; `ioutgt/testing/` holds a
copy of the project-independent VM runner for when it does.

## 12. Milestones

Numbering is shared with the target's milestone table in
`ioutgt-nvme/docs/architecture.md`; these are the library's.

| # | Deliverable | Status |
|---|-------------|--------|
| M0 | workspace + this doc | done |
| M1 | `ioutgt::uring` reactor | done — echo 0.065 syscalls/op |
| M11 | transport-abstraction refactor | done — `slotq`, generic `QueueCore<C>`, contract §5 |
| M12 | shared send harness | done — `StreamSender` |
| M13 | shared recv byte-source | done — `StreamReader` |
| M14 | multi-transport harness | done — `ioutgt::harness` + `Transport` trait |

Landed after M17: the NVMe target model, control ops and RDMA protocol
pieces moved out to `ioutgt-nvme`; the library is one crate with
features `control`, `harness`, `rdma`, and the `blk` test frontend runs
it with no NVMe code.

## 13. Risks

| Risk | Mitigation |
|------|-----------|
| Reactor orphan / lost wakeup | `uring_drop_stress.rs`; 1 s park backstop |
| io-uring crate gaps | feature probe (`ioutgt::uring::probe`) |
| DEFER_TASKRUN park subtleties | `examples/echo.rs` strace probe; non-`Send` handles enforce the mailbox rule |

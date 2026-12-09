# NVMe/RDMA transport (`ioutgt-nvme::rdma`)

A standalone binary on the shared `ioutgt::harness` queue-thread pool.
Kernel-host interop works on soft-RoCE (rxe, VM tests) and mlx5.

The transport is two layers. The protocol-neutral verbs/CM layer is
`ioutgt::rdma` (`ioutgt/src/rdma/`, feature `rdma` of `ioutgt`): `cm`
(CM channel, identifiers, events), `listener` (`RdmaListener<A:
CmAdmit>`), `cq` (reactor-driven CQ reaping), `wr` (wr_id encoding, WR
posting helpers), `stats` (WR counters and batch histograms), and the
`verbs` loopback scaffolding (tests / `test-helpers`). The NVMe layer is
`ioutgt-nvme::rdma`: `cmproto` (the `nvme_rdma_cm_*` private data),
`admit` (`NvmeAdmit`, the `CmAdmit` rule over it), `sgl`, `flow`,
`target` (the queue) and `transport` (the harness plug-in).

This doc covers only the RDMA layer. Shared parts:
[`architecture.md`](architecture.md) §2, §4, §5.1 (threads, reactor,
slots, transport contract), §5.1.2 (how RDMA plugs in), §6–§7 (NVMe
model and backends, same as TCP);
[`rdma-flow-control-nvmet-vs-spdk.md`](rdma-flow-control-nvmet-vs-spdk.md);
[`usage.md`](usage.md) (flags). Wire behavior mirrors kernel nvmet-rdma
(`drivers/nvme/target/rdma.c`). Errors become NVMe status CQEs or CM
rejects, except the cases in [Known divergences](#known-divergences),
which end as a torn-down queue.

## Wire protocol

The host SENDs a command capsule. For host-resident data the SQE `dptr`
(byte 24) holds a keyed SGL: `addr`@0 (le64), `len`@8 (24-bit),
`rkey`@11, type@15 (`parse_keyed_sgl`). The target moves data one-sided
and SENDs the CQE. No R2T, no data PDUs, no digests.

```text
 WRITE (host → target)               READ (target → host)
 host ──SEND capsule──► target       host ──SEND capsule──► target
   claim tag, lease pool buffer        claim tag, dispatch,
   RDMA READ host buf ─► slot          backend fills slot
   READ done ─► submit, dispatch       RDMA WRITE slot ─► host
 host ◄──SEND CQE────── target       host ◄──SEND CQE (QP-ordered after WRITE)
```

Host-to-target data (IO-queue `WRITE` / `DSM`) arrives one of two ways:

- **In-capsule, ≤ 4 KiB.** IOCCSZ advertises `RDMA_INLINE_DATA_SIZE`
  (4 KiB); SGLS sets the address-as-offset bit, which makes the host use
  inline data. The target copies the payload into a pool lease and
  submits; no RDMA READ round trip. The capsule's RECV is re-posted
  after the copy. That is safe: with no response yet, the host cannot
  reuse the slot.
- **Keyed SGL.** The target posts RDMA READs into the slot's pool
  segments without submitting. The READ completion submits the slot
  (`CommandFlow::on_read_done`).

Bad SGLs fail without dispatch via a queued error CQE: wrong in-capsule
descriptor type → `SGL_INVALID_TYPE|DNR`; zero length or past 4 KiB →
`DATA_SGL_LEN_INVALID|DNR`.

## Bindings: sideway (verbs) + rdma-mummy-sys (CM)

**Why not `ibverbs-sys` / `rdma-sys`?** Neither builds on the dev
boxes: `ibverbs-sys` vendors rdma-core via cmake and needs libnl dev
packages; `rdma-sys` pins a bindgen too old for current headers.

**[`sideway`](https://github.com/RDMA-Rust/sideway)** (pinned `=0.4.3`)
links the system rdma-core via pkg-config with a current bindgen. It
covers verbs: device, PD, MR, CQ + completion channel, RC QP.

sideway's CM API cannot read CONNECT_REQUEST private data
(`nvme_rdma_cm_req`, which carries the qid), reply with private data, or
`reject`. So `ioutgt::rdma::cm` calls librdmacm through
**`rdma-mummy-sys`**, sideway's own FFI layer (the types unify). It also
supplies the CQ-event calls sideway does not wrap (req_notify /
get_cq_event / ack). `cm` copies sideway's names, so it can move back
once sideway gains `Event::private_data()`,
`ConnectionParameter::setup_private_data`, `Identifier::reject`,
`setup_send_with_inv`, and access to an existing `DeviceContext`.

| Raw seam | Where |
|----------|-------|
| cm_id `ibv_context` → sideway `DeviceContext` (layout-asserted transmute; reason for the exact pin) | `Identifier::get_device_context()` |
| CM QP attributes: `rdma_init_qp_attr`, applied with raw `ibv_modify_qp` | `get_qp_attr` |
| `SEND_WITH_INV` when the host SGL asks for remote invalidation | `ioutgt::rdma::wr::wr_send_with_inv` |

## Threading: CM thread → control thread → queue thread

The CM event channel is awaited with io_uring `POLL_ADD`, but the
harness control loop is plain Tokio without a reactor. So `bind` starts
a **CM thread** (`ioutgt-rdma-cm`) with its own reactor:

```text
 CM thread (own io_uring)
 │ bind: retry rdma_bind_addr up to 120 × 250 ms (rxe GID may be late)
 │ RdmaListener<NvmeAdmit>::accept   (one CM channel serves all cm_ids)
 │   CONNECT_REQUEST ─► NvmeAdmit::admit parses CmReq;
 │                      bad recfmt / length ─► reject with its CmRej
 │                      ok ─► adopt child cm_id, keep a ConnSlot
 │   ESTABLISHED     ─► ack
 │   DISCONNECTED    ─► DREP, fire `stop`, drop the ConnSlot
 ▼ RdmaRaw<CmReq> {cm_id, req, stop} ── bounded mpsc (256) ──►

 control thread (harness plain Tokio, same as TCP)
 │ handshake = wrap as RdmaConn (no wire IO; Connect comes over the QP)
 ▼ route: qid 0 ─► admin thread, qid n ─► IO thread (n-1) % N ──►

 queue thread (pinned)  run_conn:
   clamp depth (admin ≤ 32, IO ≤ --io-queue-size)
   build PD, comp channel, CQ, QP on the cm_id's device
   INIT ─► RTR ─► RTS (CM attributes)
   Queue::install (ioutgt::queue), then MRs over its pool arena
   post all RECVs + arm CQ   ← before rdma_accept: first capsule is safe
   rdma_accept (CmRep crqsize = depth-1)
   bootstrap: receive the Connect (admin: RDMA READ its data)
   Queue::start, submit the Connect, then the reap loop
```

The cm_id crosses threads inside the `Send` types `RdmaRaw` /
`RdmaConn`; librdmacm cm_id calls are thread-safe.

## QP and CQ sizing

| Item | Value | Why |
|------|-------|-----|
| `max_send_sge`, `max_recv_sge` | 1 | Every WR is single-SGE. A bigger cap enlarges each mlx5 send WQE; `max_send_wr` × WQE then overruns `max_qp_wr` (8192) and `ibv_create_qp` fails `EINVAL`. rxe does not check this. |
| `max_send_wr` | 2 × pool pages + depth + 16, clamped to 2 × depth + 8 ..= 16384 | one data WR per contiguous pool run + one SEND per slot |
| `max_recv_wr` | depth + 8 | |
| CQ entries | send WRs + depth + 24 | a flush reports every WR |
| Completion vector | qid; 0 if rejected (rxe) | spreads interrupts; admin keep-alive is not starved by IO |
| `initiator_depth` (accept) | the QP's `max_rd_atomic` | must match, or the host NAKs extra READs → reconnect storm |
| `responder_resources` | 0 | the host never READs the target |
| RC ACK timeout | IO: 20 (≈ 4.3 s); admin: CM default | long write bursts no longer exhaust retries; admin keep-alive recovers fast |

`post_sge_runs` posts one RDMA READ/WRITE per contiguous pool run (an
unfragmented lease is one WR). This also avoids an rdma-core rxe
multi-SGE bug.

## Queue pipeline (`target.rs`, `flow.rs`)

`run_conn` owns a `Queue<Sqe, RdmaResp>` (`ioutgt::queue`: the
`QueueCore<Sqe>` slot engine, the response send list, the slot tasks)
and `RdmaQueue`, the verbs side: QP + CQ + four MRs.

`RdmaQueue` is a thin verbs shell around `CommandFlow` (`flow.rs`), a
functional core that owns the per-command state and touches no verbs
object, so it is unit-tested against a real slot engine, send list and
capsule buffer. The shell polls the CQ, hands each completion to the
flow, and posts what the flow returns as plain data:

| Event | Flow method | Shell posts |
|-------|-------------|-------------|
| RECV completion | `on_recv(capsules, idx)` → `Capsule` | `Repost`: the RECV, at once (one doorbell per capsule); `Hold`: nothing yet |
| READ completion | `on_read_done(tag)` (submits the write) | — |
| end of each CQ poll | `flush(capsules)` → `Flush` | the held capsules it released (one RECV doorbell each), then every staged READ on one doorbell |
| responses drained (one wake) | `plan_response(resp)` → `ResponseWrs` | WRITE (if read data) + SEND for the whole batch, one doorbell |
| SEND / WRITE completion | `on_response_done(tag)` (releases after the last) | — |

`on_recv` claims a tag and submits the command, or stages its host
data (a pool lease plus a READ in the poll's batch; an in-capsule
payload is copied out), or parks it, or fails it with an error CQE. It
reads the RECV buffer region only during the call: a held capsule is
read again by `flush`.

Repost RECVs one at a time, straight after `on_recv`. Batching them to
the end of the poll was measured at −3.4% on mlx5 (4k randwrite qd128)
and reverted; the shell's repost site has the details.

| MR | Covers | Used by |
|----|--------|---------|
| pool arena | data pool (also an io_uring fixed buffer) | READ target, WRITE source |
| recv bufs | per slot: 64 B SQE + 4 KiB | RECV |
| resp bufs | per slot: 16 B CQE | SEND |
| cdata buf | admin Connect data | READ |

The pool arena belongs to the `Queue`, which also registers it as an
io_uring fixed buffer. Its MR belongs to `RdmaQueue`'s `Verbs` part (QP,
CQ, MRs and their buffers); `RdmaQueue` holds its own reference to the
arena in a field declared after `verbs`, so the memory outlives the
registration however the two are released.

**Bootstrap.** The first RECV is the Connect. IO queues send its 1024 B
data in-capsule; the admin host sends it by keyed SGL, so the target
RDMA-READs it into the cdata buffer first. Bootstrap is verbs only: the
Connect then runs through the slot pipeline as the queue's first command
(`claim_tag` + `submit` after `Queue::start`, as on TCP), and the reap
loop posts its response like any other. `on_ctx` runs before it
executes.

**wr_id** = `kind << 40 | low32` (no lookup maps): RECV (1) → recv
buffer index; SEND (2), WRITE (3), READ (4) → tag. READ is a request WR
and is not counted in `inflight[]`.

**Ownership.** The reap loop alone owns the QP, the `CommandFlow`
(`inflight[]`, the parking lots, the READ batch), and the
recv/response buffers. One preallocated task per tag runs
`await_command → dispatch::execute → begin_respond → push`; slot tasks
post nothing. This is required: a parked Async Event Request must idle
only its own task. The tasks are `ioutgt::queue`'s (`Queue::start`); a
clean `Queue::shutdown` aborts them.

```text
 reap(): select! over
   comp channel ready (multishot POLL_ADD) ─► poll CQ, handle CQEs
   park-probe staged CQEs                  ─► same
   response SendList                       ─► yield once, take all,
                                              post on one doorbell
   stop.notified() (CM DISCONNECTED)       ─► teardown
   backstop, every 1 s                     ─► re-arm + re-drain CQ,
                                              liveness tick when due
 any failed completion (flush or error)    ─► teardown
```

- **Park probe:** at the reactor's sleep point the probe drains the CQ,
  so under load no comp-channel event is needed. Before sleep it arms
  the CQ and drains again. The backstop covers lost events (userspace
  verbs has no `IB_CQ_REPORT_MISSED_EVENTS`).
- **Doorbells:** one RECV repost per capsule; per CQ poll, all RDMA
  READs on one `ibv_post_send`; per wake, all responses (WRITE + SEND)
  on another. `GET_STATS` shows WR counts and batch histograms under
  `"wr"` (`recv_db` must stay all singletons).
- **Tag release:** only when **both** signaled response WRs complete
  (WRITE + SEND; SEND alone without data). Then the NIC no longer reads
  slot memory (transport contract, obligation 5). The SEND sets
  `IBV_SEND_SOLICITED` (the host CQ wakes only on solicited events) and
  becomes `SEND_WITH_INV` when the host asked for invalidation.

## Backpressure: park, never drop

Like nvmet's `rsp_wr_wait_list` and SPDK's pending queues. Both lots
live in `CommandFlow`, preallocated to the queue depth; neither grows:

| Queue | When | Behavior |
|-------|------|----------|
| `parked` | no free tag | The response SEND frees the host's SQ slot before our SEND completion frees the tag, so a correct host can send one more command. Park; drain oldest-first. More parked than the depth → host broke the depth → fatal. |
| `pool_wait` | write lease does not fit | The lease must be in the registered arena (heap is not registered), and the pool is smaller than depth × MDTS on purpose. Keep the tag; retry front-first as leases free. |

After each CQ poll, `flush` retries `pool_wait` (front only: a waiter
that still does not fit blocks those behind it), then un-parks, then
hands back the READs, so freed pages go first to commands that hold
tags, and un-parked writes share the READ doorbell. A new command does
not queue behind a non-empty lot: it tries for a tag and a lease when
it arrives. An in-capsule write keeps its RECV buffer while it waits
in either lot (`Capsule::Hold`); `flush` releases it once the payload
is copied out.

## Teardown and host loss

The QP is built by hand and passed to `rdma_accept` by number, so it is
not tied to the cm_id: `rdma_disconnect` does not flush it.

| Trigger | Path |
|---------|------|
| Graceful (DREQ) | CM thread sends DREP, drops the `ConnSlot`, fires `stop` |
| Failed completion | reap loop ends; non-flush errors log WR class + stashed SGL |
| Slot-lifecycle violation | the flow poisons the queue (a refused transition, or a response/READ completion with nothing in flight); every later flow call refuses with `Poisoned`, so the CQ batch stops at the next event; the loop ends `Ok` and logs the violation once |
| Host or completion error | tag or buffer index out of range, more commands than the depth (`command overflow`): the loop ends with the error |
| Host vanished | liveness tick: admin silent > KATO×2 + one tick → down, controller marked gone; IO queue whose controller is gone → down |

`stop` is a bare `Notify`, not the mailbox, so a fully idle queue may
see it only at the next backstop (≤ 1 s).

**Liveness.** The backstop runs the transport-neutral liveness tick
(`ioutgt-nvme/src/liveness.rs`, shared with TCP) once
`ctx.liveness_interval()` (KATO/2, clamped to 250 ms..5 s; 5 s at KATO 0)
has passed since the last one, so at most once per backstop. The KATO
is granted in whole seconds, as nvmet does, which keeps the admin
queue's expiry limit (2×KATO + one tick, at least 2.5 s) clear of the
1 s backstop cadence. Between ticks an IO queue checks
`ctx.controller_gone()` (one relaxed load) on every backstop, so it
follows a gone controller within a backstop (≤ 1 s). It passes
`core.slots.take_activity()`: every submit (`CommandFlow` and the Connect
replay) marks it. The admin queue's tick is the keep-alive check, and
counts the IO queues' traffic as being heard from; an IO queue's tick
publishes that traffic and closes the queue once its controller is gone
(admin queue closed or keep-alive expired). Any verdict but `Alive` ends
the reap loop like any other stop, through `halt` and `close_queue`.
Since every IO queue reports its traffic, RDMA controllers advertise
`CTRATT.TBKAS` like TCP ones, and a busy host stops sending Keep Alive.

Teardown takes one path whatever ended the reap loop, an error
included, so a failed response post or a fatal capsule cannot leave a
ghost controller in the registry:

1. The reap loop removes its park probe on every exit (a guard, so a
   dropped future removes it too).
2. `halt` moves the QP to the error state. This only signals: the NIC
   stops using the queue's buffers, and the host's next send is never
   acknowledged.
3. `ctx.close()` resolves parked AERs; on the admin queue it also
   marks the controller gone, so its IO queues follow on their next
   liveness tick.
4. `Queue::shutdown` closes the buffer pool, so a read parked on a full
   pool fails (`ABORT_QUEUE`) instead of waiting for pages held by
   responses the stopped reap loop will never complete, then waits up to
   10 s for executing slots (a backend op may target the arena). Drained: it unregisters the pool buffer, then
   drops `RdmaQueue` (QP, CQ, MRs) and the permit, then the queue.
   Timed out: it leaks the queue, its tasks, `RdmaQueue` and the permit.
5. The admin queue's `ctx.retire()` removes its controller from the
   registry, after the drain (nvmet's order). A Connect that the drain
   lets run (its slot task had not picked it up when the reap loop
   ended) is refused: an admin Connect on a closing queue, or after its
   controller was retired or abandoned, fails with `INVALID_FIELD`, so
   it cannot create a controller nothing would remove.

An error before `Queue::start` releases normally instead: `RdmaQueue`
(verbs first), then the unstarted queue, then the permit. After `start`,
only `Queue::shutdown` frees the verbs resources and the permit: if
`run_conn` is dropped or panics, its `ConnResources` guard halts the QP
and leaks them with the queue. The controller is not left live: the
`abandon_on_drop` guard, held until step 5, marks it gone (its IO
queues close) and removes it from the registry with
`Registry::try_remove`, which never blocks or panics during an unwind;
only if another thread holds the registry lock at that instant does the
(gone) entry stay. The `Drop` of `RdmaQueue`'s `Verbs` part
drains the comp channel before the CQ is destroyed (`ibv_destroy_cq` hangs
on unacked events). `Verbs`' field order is the verbs destroy order, and
`verbs` comes first in `RdmaQueue`; do not change either.

## Poll mode (`--poll`)

IO queues only. While commands are in flight, plus 200 µs
(`SPIN_GRACE`), the park hook spins: it drains the CQ and enters the
kernel with `GETEVENTS`, so `DEFER_TASKRUN` work (backend IO, mailbox)
keeps flowing. When idle it sleeps on events again. The admin queue
never spins (its parked AER keeps a slot busy). A spinning thread owns
its core; keep benchmark clients off it.

## CLI

Same as TCP, minus `--no-hdgst`, `--no-ddgst`, `--send-zc`,
`--recv-buf-mb`; plus `--poll`. Default socket
`$XDG_RUNTIME_DIR/ioutgt-rdma.sock` (else `/tmp/ioutgt-rdma.sock`).
`ctl` / `list` / `stat` are shared (`ioutgt::harness::client`). See
[`usage.md`](usage.md).

## Known divergences

| Gap | Effect |
|-----|--------|
| `conns` pruned only on graceful DISCONNECTED | abrupt host loss leaves its `ConnSlot` (the queue still tears down via the liveness tick); a weak-ref sweep would fix it |
| `staged_len` = min(SGL len, MDTS), not checked against NLB | an undersized host SGL ends in an RDMA remote-access error → queue teardown, not `DATA_XFER_ERROR`; RDMA protection keeps local memory safe |
| over `MAX_CONNECTIONS` (256) the harness drops the connection without `rdma_reject` | host times out instead of a CM reject (malformed connects *do* get one) |
| `bind` returns the configured address | `--listen …:0` would advertise port 0 |

## Testing

| Gate | Script | Proves |
|------|--------|--------|
| verbs loopback | `ioutgt-nvme/testing/run_rdma_loopback.sh` | the `rxe_` tests of both lib harnesses, rxe in the VM: `ioutgt`'s (verbs loopback, CQ reaping) and `ioutgt-nvme`'s (CM loopback, admin reap-error teardown) |
| bring-up | `ioutgt-nvme/testing/run_rdma_connect.sh` | rxe + kernel host: discover, connect, write/read-back `cmp`, fio verify, disconnect |
| A/B | `ioutgt-nvme/testing/run_rdma_compare.sh` | same driver vs ioutgt **and** nvmet-rdma (loop bdevs; guest tmpfs cannot back either file backend) |
| box perf | `ioutgt-nvme/testing/two_nic/realwire_rdma.sh` | mlx5, fio / fio_perf vs nvmet-rdma; `ibperf` = raw link baseline |

`ioutgt-nvme/testing/common/common.sh` picks the fabric with `TRANSPORT=tcp|rdma`;
for rdma it ignores the digest and send-zc knobs. The `fio_verify` verb
is the data-integrity gate.

Gotchas:

- **rxe (VM):** the guest re-adds the netdev IP after `rdma link add` so
  the RoCEv2 GID appears; otherwise bind can race it.
- **nvmet-rdma** listens only in `init_net`, so the target stays in the
  root netns and only the initiator NIC moves. `rdma system set netns
  exclusive` fails with `EBUSY` if any other netns exists (e.g. systemd
  `PrivateNetwork`).
- **New RoCEv2 GID** reaches the rdma_cm cache only after a carrier
  event. The driver flaps the link and re-adds the IP; else
  `rdma_bind_addr` fails `EADDRNOTAVAIL` (same for nvmet-rdma, `rping`).
- **Network managers** can remove the test IP/GID mid-run; the old
  "64k congestion wedge" was NetworkManager's DHCP loop
  ([`rdma-64k-congestion-wedge.md`](rdma-64k-congestion-wedge.md)).

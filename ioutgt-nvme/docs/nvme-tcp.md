# NVMe/TCP transport (`ioutgt-nvme::tcp`)

This doc covers only the TCP layer. Shared parts: the library spec
[`ioutgt/docs/architecture.md`](../../ioutgt/docs/architecture.md) §2,
§4, §5 (threads, reactor, slots, transport contract), this package's
[`architecture.md`](architecture.md) §4 (how the NVMe transports fill
in the contract), [`stream-sender.md`](../../ioutgt/docs/stream-sender.md)
(gather send), [`stream-reader.md`](../../ioutgt/docs/stream-reader.md)
(recv byte source), [`usage.md`](usage.md) (flags). The protocol mirrors kernel
nvmet (`drivers/nvme/target/tcp.c`); see
[`nvmet-comparison.md`](nvmet-comparison.md). After the handshake,
errors become C2HTermReq or NVMe status codes, never panics or silent
closes.

## Handshake (control thread)

Plain Tokio, one task per accepted socket (`handshake.rs`,
`transport.rs`):

```text
 accept ─► TCP_NODELAY
        ─► ICReq          PFV must be 1.0, HPDA must be 0
        ─► ICResp         MAXH2CDATA = 16 MiB
                          HDGST/DDGST = host asks AND policy allows
        ─► first capsule  must be Connect + 1024 B data (DDGST checked)
        ─► depth check    2 <= sqsize+1 <= cap
                          (cap: admin 256, IO --io-queue-size)
        ─► route by qid   qid 0 ─► admin thread, qid n ─► IO thread (n-1) % N
```

Any failure just closes the socket, with no C2HTermReq or Connect status
(a known gap). The Connect SQE is not executed here; it
moves with the socket and becomes the queue's first command.

## Per-connection task set

`run_queue()` (`connection.rs`) installs an `ioutgt::queue::Queue<Sqe,
SendWork>` (`QueueCore<Sqe>` + `SendList<SendWork>`, the pool's
fixed-buffer registration, the slot tasks) and wraps its core and send
list as `NvmeTcpQueue` for the recv and send paths. Tasks never call
each other; the queue's core and send list are their only meeting point.

```text
run_queue(QueueConn)
  ├─ Queue::install        register pool arena as io_uring fixed buffer
  │                        (best effort), reserve the send arena
  ├─ Queue::start          slot task × sqsize: loop { await_command
  │                        ─► dispatch::execute ─► begin_respond
  │                        ─► push SendWork }          "task per tag"
  ├─ liveness task         every queue: keep-alive (admin), TBKAS
  │                        traffic and controller-gone (IO)
  ├─ Queue::spawn_sender   send task: StreamSender loop
  ├─ submit(Connect SQE)
  └─ recv_loop (this task) ─► teardown on EOF / error
```

```text
   recv_loop               NvmeTcpQueue                send task
       │  await_tag ──────────► │                          │
       │  solicit() (write) ──► │ ── SendWork::R2t ──────► │ R2T
       │  submit(tag, sqe) ───► │ wake slot task:          │
       │                        │   dispatch, backend IO   │
       │                        │   push Response ───────► │ encode,
       │                        │ ◄──── release_tag ────── │ gather sendmsg
```

**No free tag → wait, do not kill.** A tag is freed only after its
response batch is sent. The host may send the next command before that.
So the recv loop waits in `await_tag`. (nvmet does not wait: it
allocates 2 × sqsize commands, and if it still runs dry the connection
errors out.)

## Recv: PDU phase machine

`recv.rs` drives a `StreamReader` (classic mode: one 64 KiB scratch
buffer per connection). Any phase can stop mid-PDU and resume on the
next recv.

```text
 Header ── PduDecoder builds one header, checks HDGST, routes it:
   CapsuleCmd, no data        await_tag, submit                 ─► Header
   CapsuleCmd, write with     await_tag, lease buffer, ONE R2T
     transport SGL            for the whole transfer (TTAG=tag) ─► Header
   CapsuleCmd, in-capsule     await_tag, lease buffer           ─► Data
   H2CData                    validate                          ─► Data
   H2CTermReq                 close, no reply

 Data ──── copy window ─► slot at (PDU offset + progress);
           CRC32C inside the copy only when DDGST is on
   window empty, H2CData tail >= 16 KiB (classic mode only):
     one recvmsg(MSG_WAITALL) scatters it into the slot's
     pool segments; CRC over them afterwards
   PDU done, no DDGST         finish(tag)                       ─► Header
   PDU done, DDGST                                              ─► Ddgst

 Ddgst ─── 4 bytes: match ─► finish(tag); mismatch ─► fail this
           command only                                         ─► Header

 finish(tag): submit once the whole transfer has arrived.
```

| Error | Result |
|-------|--------|
| HDGST mismatch | C2HTermReq `HDR_DIGEST_ERR`, close |
| DDGST mismatch | command fails `DATA_XFER_ERROR \| DNR`, write not executed, connection stays |
| Transfer > MDTS (128 KiB) | `DATA_LIMIT_EXCEEDED`, close |
| H2CData: TTAG >= sqsize, or bad `data_len` | `INVALID_PDU_HDR`, close |
| H2CData: slot not receiving, wrong cid, offset out of order, past the buffer, zero length, or `last` with bytes missing | `DATA_OUT_OF_RANGE`, close |
| Any other PDU type | `PDU_SEQ_ERR`, close |
| H2CTermReq | close, no reply |

Rules:

- **One recv in flight per socket.** The direct tail is the next bytes
  on the stream, so scratch recv is re-armed only after it lands.
- **The decoder sees only headers.** Payload goes scratch → slot or
  kernel → slot, so the codec stays sans-IO.
- **One R2T per command** (as nvmet). The host may split the data into
  several H2CData PDUs. TTAG = slot index, so there is no lookup map.

### Recv wiring (`recv.rs`)

How this transport drives `ioutgt::stream::StreamReader`
([`stream-reader.md`](../../ioutgt/docs/stream-reader.md)).

`drive_recv` builds one reader per connection:

```text
  recv_buf_bytes > 0 (never on qid 0)
     && BufRing::for_connection(..) is Some  -> new_ring(fd, ring)
  else                                       -> new(fd, 64 KiB)
```

64 KiB matches the kernel's maximum GRO/loopback burst, so one recv
takes a whole coalesced burst (about 15 x 4 KiB write capsules).

```text
  loop:
    (window, bid) = reader.fill_with_bid().await?
    if window empty: return Ok          (orderly EOF)
    step RecvPhase over the whole window:
        Header -> feed_header (PduDecoder, handle_pdu)
        Data   -> DataPhase::advance  (copy unless retained; CRC if ddgst)
        Ddgst  -> DdgstPhase::advance (verify 4 bytes)
    reader.consume(window.len())
    if phase is Data, kind is H2C, classic mode,
       and data.remaining >= H2C_DIRECT_MIN (16 KiB):
        phase = recv_tail_direct(..).await?
```

`recv_tail_direct`:

1. Split the slot range `[dest, dest + remaining)` into sub-segments
   (`fill_subsegs`, at most `MAX_SEGS`). End the `RefCell` borrow
   before any await.
2. Build one iovec per sub-segment; call `read_direct_vectored`.
3. Short total -> `RecvEnd::Closed` (orderly close mid-payload).
4. If the data digest is on, fold each sub-segment into the CRC in
   order, then go to the `Ddgst` phase. Else finish the payload and go
   to `Header`.

With the data digest off, no CRC work happens on any path.

## Send: drain everything, ship one op

The send task runs `StreamSender`. Each turn: wait for one work item,
take all others queued, ship them as one gather `sendmsg`. Headers and
digests go into a per-batch arena; read payloads are referenced in
place from slots. The transport adds two functions (`send.rs`):
`stage_send_work` (encode one item) and `release_class` (when its tag
may be freed):

| Item | Tag freed |
|------|-----------|
| R2T | never (`NoRelease`) |
| Response, no data | at send CQE (`AtCqe`) |
| Response with read data | at ZC notification (`AtNotif`); at the CQE when the batch was copied |

- **One send op in flight per connection.** Send SQEs on one socket are
  not ordered, so they are never pipelined. All connections of a
  thread still share one `io_uring_enter` at park.
- **Tag release is the memory-safety line.** The kernel reads slot
  pages during the send. Teardown waits for the send task before
  freeing the queue, or leaks it.
- C2H DDGST is computed over the slot at staging time.
- **`c2h_success`:** if the host turned off SQ flow control (Connect
  CATTR bit 2), a successful read sets SUCCESS on the C2HData and sends
  no response capsule.

### Zero-copy send (`--send-zc`, experimental)

Batches go out as `SENDMSG_ZC`. Two batches alternate, so staging goes
on while one waits for its notification. The idle sender still reaps
notifications, so tag release never waits for new work.

| Rule | Detail |
|------|--------|
| Size gate | average payload per item < `IOUTGT_ZC_MIN_BYTES` (default 12288) → copy. Pinning + IOMMU mapping costs more than copying small IO. |
| Fixed buffer | the send arena is carved from the registered pool, so headers and payloads share one `buf_index` (`IORING_SEND_VECTORIZED`, no per-send pin). First `EINVAL`/`EFAULT`/`EOPNOTSUPP` turns it off for the connection. |
| Batch cap | stop gathering at 1 MiB payload (`ZC_GATHER_CAP`) |
| Pin failure | `ENOMEM`/`ENOBUFS` (e.g. `RLIMIT_MEMLOCK`) → copy that batch |

**Why not `MSG_SPLICE_PAGES` (nvmet's way)?** Splice gives pages to the
skb and never says when they are free. That is fine for nvmet's fresh
kernel pages, but a userspace target must reuse its slots. That needs
a transmit-done signal: the `SENDMSG_ZC` notification. (io_uring also
strips `MSG_SPLICE_PAGES` from user `msg_flags`.)

### Send wiring (`send.rs`)

How this transport drives `ioutgt::stream::StreamSender`
([`stream-sender.md`](../../ioutgt/docs/stream-sender.md)):

| Constant | Value | Covers |
|---|---|---|
| `ARENA_PER_ITEM` | 64 | C2HData header 24 + HDGST 4, DDGST 4, capsule 24 + HDGST 4 |
| `IOVS_PER_ITEM` | `MAX_SEGS + 3` = 35 | Header, up to `MAX_SEGS` (32) payload segments, DDGST, capsule |

Setup:

1. At queue install (`Queue::install`, called by `run_queue` with
   `send_arena_bytes = 2 * sqsize * ARENA_PER_ITEM`), the data pool is
   registered as one fixed buffer. If that works, the pool reserves
   that many bytes as the send arena.
2. `send_loop` reads `pool.send_arena()`, asserts it is big enough, and
   pairs it with `pool.buf_index()`. If the pool is not registered,
   `pool_arena` is `None`.
3. `zc_min_avg` = env `IOUTGT_ZC_MIN_BYTES`, else
   `DEFAULT_ZC_MIN_BYTES`. `send_zc` comes from the `--send-zc` flag.

```rust
let mut sender = unsafe {
    StreamSender::new(queue.sqsize, ARENA_PER_ITEM, IOVS_PER_ITEM,
                      pool_arena, zc_min_avg)
};
sender.run(fd, send_zc, &queue.slots, &queue.send,
    |gather, work: &SendWork| {
        stage_send_work(gather, queue, work, hdr_digest, data_digest);
        release_class(work)
    }).await
```

`SendWork` (in `queue.rs`):

| Variant | Pushed by | Staged as | `release_class` |
|---|---|---|---|
| `Response(c)`, `c.data_len > 0` | slot task (`Queue::start`'s exec) | C2HData header, payload segs in place, DDGST, capsule (unless elided) | `AtNotif(c.tag)` |
| `Response(c)`, `c.data_len == 0` | slot task, `complete_receiving()` | Capsule only | `AtCqe(c.tag)` |
| `R2t { tag, cid, offset, length }` | `solicit()` (recv path) | R2T PDU | `NoRelease` |

`Completion` is `{ tag, cqe: Cqe, data_len }`. R2Ts go through the
same list as responses so their wire order is kept.

`stage_send_work` details:

- Encodes with the sans-IO `ioutgt-nvme::pdu` encoders into
  `arena_tail()`, then `push_arena()`.
- Payload: one `push_raw` per slot data segment, then
  `note_payload(data_len)`.
- DDGST: CRC32C over the slot segments, written to the arena.
- SUCCESS elision: when the host disabled SQ flow control
  (`sqhd_disabled`), data is present, and status is 0, the C2HData
  header sets the SUCCESS flag and no capsule is sent.

That is all the NVMe knowledge in the send path.

## Copy budget

The slot buffer is where payload bytes meet. It is leased per command
from the queue's `BufPool` (IO: up to MDTS 128 KiB; admin: 8 KiB).

| Path | Copies |
|------|--------|
| In-capsule data, H2CData bytes already in scratch | 1 (scratch → slot, CRC fused) |
| H2CData tail >= `H2C_DIRECT_MIN` (16 KiB) | 0 (kernel → slot) |
| C2H payload | 0 in userspace (iovec points at the slot). Default `sendmsg` copies it into the socket in the kernel; `--send-zc` pins instead |
| Backend `file` (O_DIRECT; buffered only if the store refuses) | 0 |
| Backend `memory` | 1 per direction |
| Backend `null` | 0 (reads zero-fill the slot) |

The one write copy lets a flat buffer absorb any TCP segmentation, so
backends never see transport scatter; large tails skip it. File IO from
pooled slots uses `READV_FIXED`/`WRITEV_FIXED` (pool registered as a
fixed buffer; best effort). `BackendError` maps to NVMe status in
`io::nvme_status`, like nvmet's `blk_to_nvme_status`.

## Zero-copy receive (`--recv-buf-mb`, off by default)

Each IO connection gets its own provided-buffer ring with multishot
RECV (`ioutgt/src/uring/bufring.rs`). The backend can `WRITE_FIXED` a
payload straight from ring memory. A connection uses ring mode or
classic mode, never both.

```text
 one arena = two fixed sub-buffers of recv_buf_mb/2
 ┌──────────────┬──────────────┐  IOU_PBUF_RING_INC: the kernel fills
 │ sub-buffer A │ sub-buffer B │  ONE sub-buffer over many CQEs, so a
 └──────────────┴──────────────┘  payload is contiguous = one buf_index
```

- **One ring per connection:** a CQE gives `(bid, len)` but not the
  offset, so only one consumer can track it.
- **Retain in place:** a payload that fits in the current sub-buffer
  (in-capsule data, or one H2CData PDU with the whole transfer) is used
  where it lies (`SlotData::ring`). A sub-buffer returns to the kernel
  only when all borrows end. Payloads that cross sub-buffers are copied.
- **Backpressure:** both sub-buffers busy → `-ENOBUFS` → recv waits in
  `wait_for_provide` until a write frees its borrow.
- **Falls back to classic** on admin queues, kernels without
  `IOU_PBUF_RING_INC`, a full fixed-buffer table (64 per thread, ~3 per
  ring connection), or `RLIMIT_MEMLOCK`. `RUST_LOG=debug` logs `recv
  ring engaged` or `recv ring unavailable`.
- **Why off by default:** measured perf-neutral for one connection on
  real hardware; it saves io-thread CPU at high connection counts.
  Needs `IOU_PBUF_RING_INC` (kernel ≥ ~6.12).
- **Cost:** pinned memory = connections × `recv_buf_mb`. No direct-tail
  recv in ring mode. File backends then use O_DIRECT only if `statx`
  DIO alignment allows it (ring memory is 4-byte aligned).

### Retaining a write payload (`try_retain_payload`)

In ring mode the transport tries to keep a write payload where the
kernel put it (`try_retain_payload` in `recv.rs`):

| Condition | Result |
|---|---|
| In-capsule data, or one H2CData PDU with `offset == 0` and `length ==` the full transfer, AND the whole payload fits in the current sub-buffer from the payload start | `ring.borrow(bid)`; the slot gets `SlotData::ring(..)` pointing into the ring. `DataPhase.retained = true`: no copy, only CRC |
| Otherwise | Normal path: copy from the window into the slot's leased buffer |

The borrow is released when the slot's data drops at `release_tag`
(through the `RingProvider` handle, so `ioutgt::engine` does not depend
on `ioutgt::uring`).

## Keep-alive and teardown

Every queue runs one liveness task (`spawn_liveness_task`) around the
transport-neutral tick in `ioutgt-nvme/src/liveness.rs`, shared with
RDMA: sleep `ctx.liveness_interval()` (KATO/2, clamped to 250 ms..5 s;
5 s at KATO 0; 250 ms before Connect and on an IO queue without a
controller; 5 s on an admin queue whose Connect failed), then
`ctx.liveness_tick(queue.take_activity())`, and `shutdown(fd)` on any
verdict but `Alive`. The connection then unwinds through recv EOF.

- **Admin queue: keep-alive.** Silent for more than KATO×2 + one tick →
  `KeepAliveExpired`, and the controller's `Liveness` is marked gone.
  KATO 0 = off. The KATO is granted in whole seconds, rounded up, as
  nvmet does (`DIV_ROUND_UP` at Connect and Set Features).
- **IO queue: traffic-based keep-alive** (`CTRATT.TBKAS`; not on
  discovery controllers): IO traffic counts as "heard from". A busy host
  then stops sending Keep Alive.
- **IO queue: follow the controller.** Once the controller is gone (its
  admin queue closed or its keep-alive expired), the next IO tick returns
  `ControllerGone` and the IO queue closes too, as nvmet's
  `delete_ctrl` does.

```text
 IO thread                                admin thread
 SlotArray::submit() marks activity
 liveness tick, once per interval:
   take_activity()? ─► Liveness            ─► liveness tick:
                       .mark_traffic()         .take_traffic()
                       (one relaxed store)     ─► reset last_heard
   .is_gone()? ◄────── .gone ◄──────────────── expiry / ctx.close()
   ─► shutdown(fd)
```

An IO queue's teardown marks traffic once more (as nvmet's
`nvmet_sq_destroy()`). `Liveness` is the controller's, shared by all its
queues and holding the live KATO, so IO ticks run at KATO 0 too, and a
KATO set later by Set Features arms traffic-based keep-alive on IO
queues already connected. A tick already asleep keeps its old interval
(up to 5 s), so after Set Features KATO the admin tick counts silence
only from 5 s after the change; otherwise lowering the KATO under IO
could expire the controller before the IO ticks had reported.

**Send-task death** shuts the socket down, so recv sees EOF at once.

**Teardown** (`run_queue` after the recv loop, then
`ioutgt::queue::Queue::shutdown`):

1. Abort the liveness task: it holds the raw fd, so it must be gone
   before the fd can be closed. Nothing is lost: step 2 does its last
   job.
2. `ctx.close()`: resolve parked AERs and mark the controller gone, so
   its IO queues close on their next tick (admin); or mark the
   controller's traffic (IO).
3. `Queue::shutdown`, given the socket and the permit: close the buffer
   pool, so a read parked on a full pool fails (`ABORT_QUEUE`) rather
   than wait for pages held by responses a dead or stalled send task
   will not release; wait (up to 10 s) until no slot is executing; close
   the send list; `shutdown(fd)`, which fails a parked send and ends
   the connection with a FIN; wait (up to 10 s in all) for the sender
   and any slot that started late. The sender is the send task followed
   by a flush wait, which ends once the host has acked every byte the
   socket holds (`SIOCOUTQ` reads 0). If the sender is still running
   after 1 s, abort the connection with `connect(fd, AF_UNSPEC)` (a TCP
   disconnect: RST, the write and retransmit queues purged, the fd left
   open). The abort is for a host that is gone or has stopped reading:
   a shutdown leaves its unacked data queued, which under `--send-zc`
   pins the send task's notifications, and otherwise would leave an
   orphaned socket retransmitting after the close. Kernel nvmet aborts
   the same way (`sock_no_linger()` before release).
   The cost of the abort: bytes still in the kernel's write queue are
   dropped. A C2HTermReq is always handed to the kernel before teardown
   starts, and a host that acks it within that second gets it, then
   the FIN; a host that does not (closed receive window, a segment
   still awaiting retransmit) loses it to the RST, and recovers exactly
   as it does from the TermReq, less the FES diagnostic. The close
   itself is still logged on the target. A host that sends more bytes
   after the target's `shutdown(fd)` draws a RST from the kernel either
   way, as with nvmet; the TermReq is already on its way by then.
4. Still busy, or the send task panicked (a panic can skip its ZC
   drain) → **leak** queue, tasks, socket and permit; never free
   memory the kernel may touch, and never let the fd number be reused
   under a leaked task. Else abort tasks, unregister the pool buffer,
   close the socket, return the permit.
5. Admin queue: `ctx.retire()` removes the controller from the
   registry, after the drain (nvmet's order). A Connect that the drain
   lets run is refused (`INVALID_FIELD`: the queue is closing), so it
   cannot create a controller this would miss. The permit was already returned in step 4, so for a
   moment the pool counts the connection gone while `LIST_CONTROLLER`
   still shows the controller.

If `run_queue` itself is dropped mid-flight, the started queue leaks, and
so do the socket and the permit. The socket is shut down, not closed, so
the host sees the connection end, except when the drop lands inside
`Queue::shutdown` before the `shutdown(fd)` in step 3: the socket then leaks
without being shut down. The controller does not leak: the
`abandon_on_drop` guard, held until step 5, marks it gone (its IO queues
close) and removes it from the registry with `Registry::try_remove`,
which never blocks or panics during an unwind; only if another thread
holds the registry lock at that instant does the (gone) entry stay.

There is no `--poll` on TCP; busy-poll is RDMA-only
([`nvme-rdma.md`](nvme-rdma.md)).

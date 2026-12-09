# StreamSender: the gather-send harness for stream transports

`StreamSender` (`crates/ioutgt-stream/src/lib.rs`) is the send path of
a stream transport. It takes completed work from a queue, packs many
items into one vectored send, and ships it. In zero-copy (ZC) mode it
also holds back slot reuse until the kernel drops its page references.

It knows nothing about NVMe. The transport gives it one closure that
stages one work item. NVMe/TCP is the only user today. NBD is planned.
The recv side is [`StreamReader`](stream-reader.md).

---

## 1. Why a separate harness

A simple send path does one `write` per PDU. On a busy 100G link that
causes three problems:

| Problem | What `StreamSender` does |
|---|---|
| One syscall (and reactor park) per small PDU | Gathers many PDUs into one `sendmsg` |
| One payload copy into the kernel | References slot payloads in place; optional `SENDMSG_ZC` |
| Two send SQEs on one socket have no order guarantee | Exactly one send op in flight per connection; short sends resume on the same batch |

The pieces that solve this (header arena, iovec gather, ZC with copy
fallback, short-send resume, notification reaping, double buffering)
are not NVMe-specific, so they live in their own crate.

---

## 2. Layering

```text
        ioutgt-nvme-tcp      transport: PDU encode + staging closure
              |
              v
        ioutgt-stream        StreamSender: batching, ordering, ZC policy
           |        |
           v        v
  ioutgt-core       ioutgt-uring
  . SlotArray<C>    . GatherBatch    (arena + iovec mechanics)
  . SendList<W>     . ops::sendmsg*, send_zc_vec_fixed_raw
  . BufPool         . SendZcOp, ZcNotif
  (no IO)           (no protocol)
```

Per connection, three kinds of task share one queue's slot engine and
send list (owned by an `ioutgt_queue::Queue`; the recv and send paths
reach them through `NvmeTcpQueue`) and never call each other:

```text
  recv loop --claim_tag/submit--+        +--push SendWork-- slot tasks
                                v        v
                  +-------------------------------+
                  | Queue core + send list        |
                  | (1 thread, no locks)          |
                  |  SlotArray<Sqe>  slots + tags |
                  |  SendList<SendWork>  FIFO     |
                  +-------------------------------+
                                |  work.next()
                                v
                  send loop: StreamSender --> socket
```

Slot tasks and the recv path (for R2T) push `SendWork`. The send loop
pulls it. That is the only coupling.

---

## 3. Data structures

```text
  StreamSender                                   [ioutgt-stream]
    batches: [GatherSendBatch; 2]
       gather: GatherBatch  ------------------>  [ioutgt-uring]
       tags_at_cqe, tags_at_notif: Vec<u16>
       pending_notifs: Vec<ZcNotif>  --------->  [ioutgt-uring]
    inflight: VecDeque<usize>    (<= 2)
    vec_fixed_ok, zc_min_avg, zc_* counters

  run() borrows, for its whole duration:
    &SlotArray<C>   release_tag()                [ioutgt-core]
    &SendList<W>    next / try_next / poll_next  [ioutgt-core]
```

The sender owns its batches. It only borrows the slots and the work
list.

### 3.1 `GatherBatch` (`ioutgt-uring/src/sendbatch.rs`)

Pure byte/pointer plumbing: a header arena, an iovec list, and a
short-send cursor. No tags, no async.

| Field | Meaning |
|---|---|
| `arena_ptr`, `arena_len` | Header arena. Heap-owned (`_arena_owner`), or borrowed from the registered data pool |
| `buf_index: Option<u16>` | Fixed-buffer index of the pool arena. `Some` enables the vectored fixed-buffer ZC send |
| `arena_used` | Bytes used in the arena |
| `iovs`, `iov_cap` | Gather list and its hard cap (clamped to `UIO_MAXIOV` = 1024) |
| `live` | First iovec not yet fully sent |
| `msghdr` | `sendmsg` descriptor, pointed at `iovs[live..]` before each submit |
| `payload_bytes`, `payload_items` | Payload totals this round (headers excluded) |

| Method | Does |
|---|---|
| `new(arena_bytes, iov_cap)` | Heap arena (at least 4 KiB) |
| `from_pool_arena(ptr, len, buf_index, iov_cap)` | `unsafe`: arena borrowed from the registered pool |
| `arena_tail()` / `push_arena(n)` | Encode a header at the tail, then publish `n` bytes as an iovec |
| `push_raw(ptr, n)` | Add a payload reference in place. Merges with the previous iovec if byte-contiguous |
| `note_payload(bytes)` | Count one payload item (feeds `avg_payload`) |
| `payload_bytes()`, `avg_payload()` | Totals for the copy/ZC choice and the gather cap |
| `fits(arena_need, iovs_need)` | Room for one more worst-case item? |
| `msghdr()` / `live_iov()` | Unsent suffix, as a `msghdr` or as `(iov ptr, count)` |
| `advance(n)` | Consume `n` sent bytes; `true` when all sent |
| `reset()` | Recycle for the next round |

Because `push_raw` merges contiguous chunks, a batch of only headers
(for example many R2Ts) becomes a single iovec.

### 3.2 Send ops (`ioutgt-uring/src/ops.rs`)

| Function | Opcode | Returns | CQEs |
|---|---|---|---|
| `sendmsg_raw(fd, msghdr)` | `SENDMSG` | `RawOp` -> `io::Result<u32>` | 1 |
| `sendmsg_zc_raw(fd, msghdr)` | `SENDMSG_ZC` | `SendZcOp` | 2 |
| `send_zc_vec_fixed_raw(fd, iov, n, buf_index)` | `SEND_ZC` + `VECTORIZED` + fixed buf | `SendZcOp` | 2 |

All are `unsafe`: the memory must stay valid until the terminal CQE.
Both ZC ops request `REPORT_USAGE`.

```text
  SendZcOp
    |-- CQE 1: op.sent().await  -> bytes accepted (like sendmsg)
    '-- CQE 2: op.into_notif()  -> ZcNotif future, yields `copied: bool`
               fires when the kernel drops its last page reference.
               Until then the arena and slot buffers MUST NOT be reused.
```

Always take `into_notif()`, even when `sent()` fails. A failed ZC send
can still pin pages (`F_MORE`). If it pinned nothing, the notif future
resolves at once. `copied == true` means the kernel copied after all
(always true on loopback).

### 3.3 `GatherSendBatch` (private)

One `GatherBatch` plus the tag bookkeeping:

| Field | Meaning |
|---|---|
| `gather` | The `GatherBatch` |
| `arena_per_item`, `iovs_per_item` | Transport's worst-case sizes, for `fits()` |
| `tags_at_cqe` | Tags to release when the send completes |
| `tags_at_notif` | Tags to release after all notifs are reaped |
| `pending_notifs` | One `ZcNotif` per ZC op issued. More than one only after short sends (capacity 8) |

Sizing per batch, from `sqsize = n`: arena `n * arena_per_item`; iovec
cap `n * iovs_per_item + iovs_per_item` (then clamped to 1024); each
tag vector `n`.

### 3.4 `Staged`: the transport's verdict

The staging closure returns one value per item. This is the whole
protocol contract:

| Variant | Meaning | Where the tag goes |
|---|---|---|
| `NoRelease` | No tag to free (NVMe R2T: slot stays `Receiving`) | nowhere |
| `AtCqe(tag)` | Op references no slot memory (capsule only) | `tags_at_cqe` |
| `AtNotif(tag)` | Op references slot buffers in place | `tags_at_notif` |

### 3.5 `StreamSender` and `ZcStats`

| Field | Meaning |
|---|---|
| `batches: [GatherSendBatch; 2]` | Double buffer: stage one while the other waits for notifs |
| `inflight: VecDeque<usize>` | Batches waiting for notifs, oldest first (at most 2) |
| `vec_fixed_ok` | Use the vectored fixed-buffer ZC op. Starts `true` when a pool arena was given |
| `zc_min_avg` | Minimum average payload per item for a batch to use ZC |
| `zc_batches`, `zc_copied`, `zc_fallbacks` | Counters, returned by `stats()` as `ZcStats` |

| `ZcStats` field | Counts |
|---|---|
| `zc_batches` | Batches retired with at least one notif outstanding |
| `zc_copied` | Notifs that reported the kernel copied anyway |
| `zc_fallbacks` | ZC sends refused with `ENOMEM`/`ENOBUFS` and sent by copy |

High `zc_copied` or `zc_fallbacks` means ZC is not paying off.

Public constants:

| Name | Value | Meaning |
|---|---|---|
| `DEFAULT_ZC_MIN_BYTES` | 12288 | Default `zc_min_avg`. Measured copy/ZC crossover; depends on NIC and IOMMU |
| `ZC_GATHER_CAP` (private) | 1 MiB | Stop gathering a ZC-bound batch at this much payload |

### 3.6 Constructor

```rust
pub unsafe fn new(
    sqsize: u16,
    arena_per_item: usize,
    iovs_per_item: usize,
    pool_arena: Option<(*mut u8, u16)>,  // (ptr, buf_index)
    zc_min_avg: usize,
) -> StreamSender
```

- `pool_arena = Some((ptr, idx))`: a registered region of at least
  `2 * sqsize * arena_per_item` bytes, from
  `BufPool::reserve_arena`. Batch 0 takes the first half, batch 1 the
  second. Arena and payloads then share one `buf_index`, so a batch
  can ship with `send_zc_vec_fixed_raw`: no per-send page pin or IOMMU
  map.
- `None`: heap arenas; ZC uses plain `SENDMSG_ZC`.
- Safety: `ptr` must cover that size and stay alive and unaliased for
  the sender's whole life. Nothing can check this.

### 3.7 What the harness touches in `ioutgt-core`

| Type | Role for the sender |
|---|---|
| `SendList<W>` | FIFO of work. `push` rings the send-loop waker. `try_next` (no wait), `poll_next`, `next`. After `close()`, queued work comes out first, then `None` |
| `SlotArray<C>` | Slots, LIFO tag freelist, data pool. `release_tag(tag)` is the sender's only write: `Responding -> Free`, drops the slot's data lease back to the pool, wakes a recv path parked in `await_tag` |
| `Slot<C>` | `data: RefCell<SlotData>`: a pool lease (one or more page segments), an owned fallback buffer, or (recv ring) a ring region. The sender reads read-payload segments from it |

Slot lifecycle; the sender acts only at the end:

```text
  Free --claim_tag--> Receiving --submit--> Ready --await_command-->
   ^                     |  |                            Executing
   |                     |  '-- R2T: stays Receiving        |
   |                     |                                  | begin_respond
   |                     '-- respond_receiving -------> Responding
   |                         (e.g. data digest error)       |
   '-------------------- release_tag (send path) -----------'
```

---

## 4. The send loop

### 4.1 `run()`

```rust
pub async fn run<C: Copy, W, F>(
    &mut self, fd: i32, send_zc: bool,
    slots: &SlotArray<C>, work: &SendList<W>, mut stage: F,
) -> io::Result<()>
where F: FnMut(&mut GatherBatch, &W) -> Staged
```

`run()` calls `send_batches()`, then **always** calls `drain()`, then
returns the result. Every exit (close, send error, `WriteZero`) drains,
because the caller frees the arena and slot memory right after the
send task ends.

### 4.2 One turn of `send_batches()`

```text
  +-> 1. first item  = carry, else next_work_reaping()   (4.3, 7.3)
  |   2. idx         = acquire()  free batch; reap oldest if both busy
  |   3. carry       = stage_batch(first + every ready item)    (5)
  |   4. use_zc      = send_zc && avg_payload() >= zc_min_avg
  |      ship_batch(use_zc)  one op; loop only on short send   (6)
  |   5. retire(idx) release AtCqe tags; queue ZC batch          (7)
  '----------------------------------------------------------------
```

`next_work_reaping()` returning `None` (list closed) ends the loop with
`Ok`. An error from `ship_batch` ends it with that error.

`carry` holds an item that did not fit. It starts the next round. It
is never pushed back to the list.

The copy/ZC choice is **per batch**, because the batch is one send.
The average payload per item is the signal: a steady workload is all
small or all large, and ZC only wins when the payload outweighs the
pin + IOMMU map cost.

---

## 5. Staging one batch

```text
  stage_batch(batch, first, work, stage, cap):
    item = first
    loop:
      if !batch.fits()         -> return Some(item)  (carry)
      match stage(&mut gather, &item):
        NoRelease    -> -
        AtCqe(t)     -> tags_at_cqe.push(t)
        AtNotif(t)   -> tags_at_notif.push(t)
      if cap is Some(zc_min)
         && avg_payload >= zc_min
         && payload_bytes >= ZC_GATHER_CAP  -> return None
      item = work.try_next()   (none left -> return None)
```

| Rule | Why |
|---|---|
| `fits()` uses the worst-case item size, before staging | Staging can never overrun the arena or the iovec cap |
| `cap = Some(zc_min_avg)` only when `send_zc` is on | Only ZC batches pin pages; copy batches gather freely |
| Cap at 1 MiB of payload | Bounds pinned pages per send, first-byte latency, and one connection's share of the memlock budget |
| The first item always stages | A single PDU larger than the cap still makes progress |

One read response with data and digests, in the batch:

```text
  arena:  [ C2HData hdr | DDGST | resp capsule ]
  iovecs:  1 -> C2HData hdr            (arena)
           2 -> slot payload seg 0     (in place, no copy)
           .. -> more payload segs     (if the lease is scattered)
           3 -> DDGST                  (arena)
           4 -> resp capsule           (arena)
```

DDGST and the capsule are next to each other in the arena, so
`push_raw` merges them into one iovec. Only headers and digests are
written to the arena. Payload bytes do not move.

---

## 6. Shipping: one op, short-send loop, fallbacks

`ship_batch(fd, batch, zc, &mut zc_fallbacks, &mut vec_fixed_ok)`:

```text
  loop:
    if use_zc:
      fixed = batch.buf_index() if vec_fixed_ok
      op = fixed ? send_zc_vec_fixed_raw(live_iov, idx)
                 : sendmsg_zc_raw(msghdr)
      res = op.sent().await
      pending_notifs.push(op.into_notif())     <- BEFORE checking res
      on error: see table
    else:
      n = sendmsg_raw(msghdr).await?
    if n == 0             -> Err(WriteZero)
    if gather.advance(n)  -> Ok   (all sent)
    else                  -> loop: re-issue unsent suffix, same batch
```

| Result | Action |
|---|---|
| `Ok(n)`, all sent | Done |
| `Ok(n)`, short | `advance(n)` skips sent iovecs and trims the partial one in place. Re-issue on the same batch, still ZC if it was ZC. This adds another notif |
| `Ok(0)` | `Err(WriteZero)` |
| `EINVAL`/`EFAULT`/`EOPNOTSUPP` on the fixed op | Kernel lacks `IORING_SEND_VECTORIZED`. Set `vec_fixed_ok = false` for the rest of the connection; retry as plain `SENDMSG_ZC` |
| `ENOMEM`/`ENOBUFS` on a ZC op | Memlock (`RLIMIT_MEMLOCK`) budget hit; it is shared across connections. `zc_fallbacks += 1`; send the rest of this batch by copy. Not a connection error |
| Any other error | Return it (run() still drains) |

Why push the notif first: a failed ZC send may still hold pinned
pages. Only a stashed handle makes `drain()` wait for them.

ZC is an optimization. No correctness depends on it.

---

## 7. The zero-copy lifecycle

With ZC, the kernel holds the slot pages until the peer ACKs the data.
Reusing a slot before that corrupts data on the wire. So payload tags
wait for the notification, and the loop must never deadlock waiting.

### 7.1 Tag release

| Class | Released in | When |
|---|---|---|
| `AtCqe` | `retire()` | Right after the send completes |
| `AtNotif` | `recycle()` | After every notif of the batch is reaped |
| `NoRelease` | - | - |

`retire(idx)`: release all `tags_at_cqe`. If the batch has no pending
notifs (copy send, or every ZC attempt fell back), `recycle()` it now.
Otherwise `zc_batches += 1` and push `idx` on `inflight`.

`reap(idx)`: await each notif (count `copied` in `zc_copied`), then
`recycle()`: release `tags_at_notif` and `reset()`.

### 7.2 Double buffer

```text
  time ------------------------------------------------------------>
  batch A: [stage][ship] ....wait notifs (~1 RTT).... [reap]
  batch B:              [stage][ship] ....wait notifs.... [reap]
                         ^ B works while A waits.
                           Sends never overlap: wire order is kept.
```

`acquire()`: if both batches are in `inflight`, `reap_oldest()` first.
Then return the batch not in `inflight`.

### 7.3 Anti-deadlock: `next_work_reaping()`

The trap: all tags are notif-gated and the host is idle. No new work
arrives, and only a notif can free a tag. Waiting only for work would
hang.

```text
  inflight empty?  -> work.next().await
  else poll both, in one poll_fn:
     work.poll_next()                  -> Ready(item): return it
     poll_notifs(oldest batch notifs)  -> all done: pop it from
                                          inflight, recycle(), loop
```

`poll_notifs` polls each notif once and removes finished ones. It never
drops an unfinished future. Rule: **tag release never depends on new
work arriving.**

---

## 8. Teardown

Driven by `Queue::shutdown` (`crates/ioutgt-queue/src/teardown.rs`),
which `run_queue` in `crates/ioutgt-nvme-tcp/src/connection.rs` calls
with the socket and the permit:

```text
  recv loop ends (EOF / error / protocol term)
        |
  close the buffer pool       -> BufPool::close(): reads parked on a
                                 full pool give up (ABORT_QUEUE); the
                                 pages they wait for are held by
                                 responses this sender may never send
        |
  quiesce: wait for executing slots == 0
        |
  send.close()                -> SendList::close()
  unwedge: shutdown(fd)       -> FIN after what is already queued; a
                                 send parked on a full socket fails
        |
  send_batches() returns (None from next, or a send error)
        |
  run() -> drain():
        . reap every batch on inflight
        . reap both batches again (covers a batch a send error left
          mid-ship: not on inflight, but may hold notifs)
        |
  wait for send task to finish (and executing slots == 0 again)
        |-- not after 1 s: connect(fd, AF_UNSPEC)  (TCP abort; the fd
        |                  stays open) -> RST, write + retransmit
        |                  queues purged: skbs the host never acked
        |                  are freed, so their ZC notifs fire; wait on
        |-- finished: queue memory can be freed, then the socket closed
        '-- timeout:  leak the queue, tasks, socket and permit (never
                      free memory the kernel may still touch)
```

The abort is what bounds the notification drain. A notif fires only
once the kernel frees the last skb holding the batch's pages, and data a
host never acked (it stopped reading, or is unreachable) stays in the
write queue after `shutdown(SHUT_RDWR)`; the drain would then outlast
the teardown budget and leak the connection. Kernel nvmet gets the same
abort from `sock_no_linger()` on release; `SO_LINGER` acts only on
close, and the fd must stay open until the send task has finished.

`Drop for StreamSender` has a `debug_assert!` tripwire: `inflight`
must be empty and no batch may hold notifs. A trip means some path
shipped ZC ops without draining, which is a use-after-free risk.

---

## 9. Invariants

1. **No steady-state allocation.** Arenas, iovec lists, tag vectors,
   and notif vectors are allocated in `new()`. The loop only resets.
   The notif vector can grow only after more than 8 short sends in one
   batch.
2. **No locks, no atomics.** One thread. `SendList` and `SlotArray`
   use `Cell`/`RefCell` and wakers.
3. **One send op in flight per connection.** Double buffering overlaps
   waits, not sends. (The queue thread's single `io_uring_enter` still
   submits this send together with other connections' SQEs; see
   `nvme-tcp.md`.)
4. **ZC gating.** A tag whose payload is in a batch's iovecs is freed
   only after all of that batch's notifs are reaped.
5. **Drain on every exit.** `run()` drains before returning; the
   `Drop` tripwire checks it.
6. **No deadlock.** Tag release never waits for new work.

---

## 10. NVMe/TCP wiring (`crates/ioutgt-nvme-tcp/src/send.rs`)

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

That is all the NVMe knowledge in the send path. A new transport
supplies its own closure and sizes.

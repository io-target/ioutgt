# StreamReader: the recv byte source for stream transports

`StreamReader` (`crates/ioutgt-stream/src/reader.rs`) is the byte
plumbing of a stream transport's recv path. It holds the socket fd,
issues the recv ops, and hands the transport a window of received
bytes. For large payloads it can receive straight into caller memory.

It knows no protocol and no slots. It deals only in byte windows and
caller-supplied iovecs. Framing, header decode, digests, R2T
reassembly, and dispatch stay in the transport. NVMe/TCP is the only
user today. The send side is [`StreamSender`](stream-sender.md).

---

## 1. Why it is an object, not a closure

Send is **push**: drain work, stage, ship. The harness drives the loop
and calls a staging closure.

Recv is **pull**: read bytes, decode a header, then branch (payload,
digest, R2T, wait for a free tag). Those branches are protocol
decisions, so the transport must drive the loop. The shared part is
therefore a byte source that the transport pulls from.

```text
  socket --> StreamReader --> window (&[u8]) --> RecvPhase machine
             . fill/consume                      [ioutgt-nvme-tcp]
             . read_direct_vectored <-- iovecs --  PduDecoder, digests,
               (large tail into slot segments)     R2T, dispatch
```

The reader uses only `ioutgt-uring` (`ops::recv`, `ops::recvmsg_raw`,
`ops::recv_multi`, `BufRing`). It uses nothing from `ioutgt-core`.

---

## 2. Two backing modes

```rust
pub struct StreamReader { fd: i32, mode: Mode }
enum Mode { Classic(ClassicMode), Ring(RingMode) }
```

| | Classic | Ring |
|---|---|---|
| Constructor | `StreamReader::new(fd, cap)` | `StreamReader::new_ring(fd, ring)` |
| Buffer | One scratch `Box<[u8]>` of `cap` bytes | The connection's own `BufRing` (2 sub-buffers) |
| Recv op | One `ops::recv` per refill | One multishot `ops::recv_multi`, re-armed when it ends |
| Large-tail direct path | `read_direct_vectored` | Not allowed |
| Zero-copy write payload | Direct tail only | Payload retained in place in the ring |
| Used when | Default; always on the admin queue | `--recv-buf-mb > 0` and `BufRing::for_connection` succeeds |

Shared API:

| Method | Does |
|---|---|
| `fill()` | Return the unconsumed window; recv first if it is empty. Empty slice = orderly EOF |
| `fill_with_bid()` | Same, plus the ring sub-buffer id (`Some` in ring mode, `None` in classic) |
| `consume(n)` | Mark `n` bytes of the window as processed |
| `is_ring()`, `ring()` | Mode query; the ring handle in ring mode |
| `read_direct_vectored(iovs)` | `unsafe`; classic only (3.2) |

The reader never closes `fd`. The connection's `OwnedFd` is the only
owner and drops last, so in-flight ops are orphaned safely.

---

## 3. Classic mode

### 3.1 `fill` / `consume`

```rust
struct ClassicMode {
    buf: Option<Box<[u8]>>, // None only during the recv await
    filled: usize,          // valid bytes after the last recv
    pos: usize,             // consumed prefix
}
```

```text
  buf: [ consumed | window ............ | unused ......... ]
       0          pos                   filled             cap

  fill():  if pos == filled:
               take buf -> ops::recv(fd, buf).await -> put buf back
               pos = 0; filled = n         (n == 0 -> empty = EOF)
           return buf[pos..filled]
  consume(k): pos += k      (next fill returns the rest, no syscall)
```

`buf` is an `Option` because `ops::recv` is an owned-buffer op: the
buffer moves into the op and comes back on completion. A header or
payload split across two recvs is handled by the transport's own state.
The reader just returns the next window.

### 3.2 `read_direct_vectored`: large tail into the slot

When a large payload tail has not arrived yet, copying it through the
scratch buffer costs an extra copy. Instead the transport passes
iovecs that point at the slot's data segments:

```rust
pub async unsafe fn read_direct_vectored(
    &mut self,
    iovs: &mut [libc::iovec],
) -> io::Result<u32>   // bytes received; short only on EOF
```

```text
  precondition: classic mode, window empty (debug_assert)
  total = sum(iov_len); done = 0; idx = 0
  while done < total:
      msghdr over iovs[idx..]
      n = recvmsg_raw(fd, msghdr) [MSG_WAITALL] .await?
      if n == 0: break                 <- EOF mid-payload
      done += n
      advance iovs/idx past n bytes    <- resume point
  return done
```

One scatter `recvmsg` fills all segments, contiguous or scattered.
`MSG_WAITALL` makes one completion the normal case. The loop only
resumes a short (non-zero) return at the right place, and reports EOF
as a short total. `iovs` is left advanced past the received bytes.

The reader computes no digest. The caller does the CRC after the
segments are full (§5, `recv_tail_direct`).

### 3.3 Safety and cancellation

| Who | Guarantees |
|---|---|
| `read_direct_vectored` | Awaits each op inline, so no recv is in flight after it returns. If the whole future is dropped mid-await, the reactor's orphan protocol keeps the op's slab entry until the terminal CQE |
| Caller (`# Safety`) | Every iovec buffer is valid and exclusively borrowed for writes until the future resolves. In NVMe/TCP: slot memory, slot state `Receiving`, queue kept alive by the recv task's `Rc` |

The reader keeps no op across calls, so it has no `Drop` tripwire
(unlike `StreamSender`, which keeps ZC notifs between turns).

---

## 4. Ring mode

### 4.1 The ring (`ioutgt-uring/src/bufring.rs`)

`BufRing::for_connection(ring_bytes)` builds a provided-buffer ring for
**one** connection. A shared ring is unsafe: a recv CQE gives only
`(bid, len)`, and the running per-buffer offset is tracked in
userspace, so two readers would mix their bytes.

| Property | Value |
|---|---|
| Sub-buffers | Exactly 2 (`NBUFS`), each `ring_bytes / 2` rounded down to a page, at least one page |
| Mode | Incremental (`IOU_PBUF_RING_INC`): one buffer takes many CQEs at a rising offset while `F_BUF_MORE` is set |
| Fixed buffers | Each sub-buffer is registered, so the backend can `WRITE_FIXED` from it. `for_connection` returns `None` (classic fallback) if registration fails |
| `bgid` | From a thread-local pool (64 ids); freed on drop |
| Size flag | `--recv-buf-mb` per connection; default 0 = off |

Buffer bookkeeping:

| Call | Effect |
|---|---|
| `recv_off(bid)` / `recv_advance(bid, len)` | Where the next chunk of `bid` starts |
| `recv_done(bid)` | Reader is done with `bid`. Re-provide now if no borrows, else mark `awaiting` |
| `borrow(bid)` / `release(bid)` | A retained write holds `bid`. The last `release` re-provides if `awaiting` |
| `provide_gen()` / `wait_for_provide(since)` | Park the reader until a buffer comes back |

### 4.2 `fill` in ring mode

```text
  cur chunk has unconsumed bytes?  -> return them (same bid)
  cur chunk fully consumed:
      if !buf_more: ring.recv_done(bid)
      cur = None
  loop:
      no armed op?  armed_gen = provide_gen(); op = recv_multi(fd, bgid)
      match op.next().await:
        Some(Ok(chunk)):
            if !chunk.more: op = None        (re-arm next time)
            off = recv_off(bid); if buf_more: recv_advance(bid, len)
            cur = chunk; return buf(bid)[off .. off+len]
        Some(Err(ENOBUFS)):                  (both buffers out)
            op = None; wait_for_provide(armed_gen).await
        Some(Err(e)): return Err(e)
        None: return EOF
```

`armed_gen` is taken when the op is armed, not when it parks. The
kernel can fill both buffers and queue `ENOBUFS` before userspace
drains the earlier CQEs and re-provides those buffers. Comparing with
the arm-time generation sees those re-provides and re-arms at once,
instead of parking forever.

Parking on `ENOBUFS`, instead of re-arming at once, avoids a busy loop
that would starve the slot tasks whose writes give buffers back.

### 4.3 Zero-copy write payload (transport side)

In ring mode, NVMe/TCP tries to keep a write payload where the kernel
put it (`try_retain_payload` in `recv.rs`):

| Condition | Result |
|---|---|
| In-capsule data, or one H2CData PDU with `offset == 0` and `length ==` the full transfer, AND the whole payload fits in the current sub-buffer from the payload start | `ring.borrow(bid)`; the slot gets `SlotData::ring(..)` pointing into the ring. `DataPhase.retained = true`: no copy, only CRC |
| Otherwise | Normal path: copy from the window into the slot's leased buffer |

The borrow is released when the slot's data drops at `release_tag`
(through the `RingProvider` handle, so `ioutgt-core` does not depend on
`ioutgt-uring`).

---

## 5. NVMe/TCP wiring (`crates/ioutgt-nvme-tcp/src/recv.rs`)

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

---

## 6. Invariants

1. **No steady-state allocation.** Classic: the scratch buffer is
   allocated once in `new()`. Ring: the ring is allocated once per
   connection. `read_direct_vectored` builds its `msghdr` on the
   stack.
2. **No locks, no atomics** on our side (the ring tail is a release
   store shared with the kernel).
3. **One outstanding recv.** Classic `fill` recvs only when the window
   is empty. The direct tail runs only after the window is drained, and
   it is the next bytes on the stream, so nothing is reordered. Ring
   mode has one multishot op, and the direct path is off.
4. **Protocol-blind and slot-blind.** Byte windows and caller iovecs
   only.
5. **The reader never closes `fd`.**
6. **Cancellation safety** comes from the reactor's orphan protocol,
   not from reader state.
7. **A ring buffer is never re-provided while borrowed** (checked by a
   `debug_assert` in `kernel_provide`).

---

## 7. StreamReader vs StreamSender

| | `StreamSender` | `StreamReader` |
|---|---|---|
| Direction | push: drain work, ship | pull: read, decode, branch |
| Protocol seam | staging closure the harness calls | byte source the transport calls |
| Slot knowledge | generic `C`/`W`; calls `release_tag` | none |
| Uses | `ioutgt-core` + `ioutgt-uring` | `ioutgt-uring` only |
| Hard part | ZC notif lifetime, double buffer, anti-deadlock | raw-pointer `MSG_WAITALL` recv; ring offsets and `ENOBUFS` park |
| State held across awaits | ZC notifs -> `Drop` tripwire | none -> no tripwire |
| Digest | computed while staging, over slot segments | computed by the transport |

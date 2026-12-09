# NVMe-oF/RDMA target flow control: nvmet-rdma vs SPDK vs ioutgt

Read from source: Linux `drivers/nvme/target/rdma.c` (tree
`v7.4-rc2-717`) and SPDK `lib/nvmf/rdma.c` (tree `v23.05-pre-636`).
Line numbers are for those trees. ioutgt: `ioutgt-nvme/src/rdma/flow.rs`
(`CommandFlow`, the decisions) and `target.rs` (the verbs shell).
See also [`rdma-64k-congestion-wedge.md`](rdma-64k-congestion-wedge.md).

## Summary

All three use the same model:

1. A **credit** on outstanding work, sized from the queue depth.
2. Over the credit, a command is **parked on a FIFO**, not dropped. A
   completion frees credit and retries the FIFO head.
3. **No congestion control** (no CNP handling, no rate limit). All
   assume a lossless fabric (PFC/DCQCN).

| | nvmet-rdma | SPDK | ioutgt |
|---|---|---|---|
| Credits | 1: `sq_wr_avail` (send WRs) | 3: iobuf pool, read depth, send depth | tags + buffer pool; SQ sized for the worst case |
| Window | `send_queue_size + 1` | read = qd, send = 2 × qd, data = iobuf pool | qd tags, pool (8 MiB default) |
| Park FIFOs | `rsp_wr_wait_list` | `pending_buf_queue`, `pending_rdma_read_queue`, `pending_rdma_write_queue` | `parked` (no tag), `pool_wait` (no buffer) |
| Data path | `rdma_rw` API | hand-built WRs from iobufs | single-SGE WR per contiguous pool run |
| RECV | SRQ (default 1024, min 256) or per queue | per qpair or SRQ | per queue |
| READ depth | negotiated ORD/IRD | `max_read_depth` counter | negotiated ORD/IRD |

## nvmet-rdma: one credit, one list

```text
 handle_command ─► execute_command: sq_wr_avail -= 1 + n_rdma
                    │ >= 0                       │ < 0
                    ▼                            ▼
             post READ/WRITE + SEND       undo; park on rsp_wr_wait_list
                    │                            ▲
                    ▼                            │ oldest first
             release_rsp: sq_wr_avail += 1 + n_rdma; process_wr_wait_list
```

- Sizing, `nvmet_rdma_create_queue_ib` (:1285): `max_send_wr =
  send_queue_size + 1` (+1 for drain); `max_rdma_ctxs =
  send_queue_size × rdma_rw_mr_factor()`; CQ = `recv_queue_size + 2 ×
  send_queue_size`; `sq_wr_avail = max_send_wr` (:1337).
- `1 + n_rdma` = one response SEND + the WRs `rdma_rw_ctx_init` returns
  (:911). Charge in `nvmet_rdma_execute_command` (:957), park in
  `nvmet_rdma_handle_command` (:1003), release in
  `nvmet_rdma_release_rsp` (:674).
- rsp pool: `2 × recv_queue_size` (`nvmet_rdma_alloc_rsps`), with a
  `kzalloc_obj` fallback. Only if that fallback also fails does
  `nvmet_rdma_recv_done` drop the command ("silently drop and have the
  host retry", :1062). That is outside the WR credit.

## SPDK: three credits, three FIFOs

```text
 NEED_BUFFER ─────────► TO_CONTROLLER_PENDING ─────► RDMA READ
 pending_buf_queue      pending_rdma_read_queue
 (per poll group)       send_depth + n     <= max_send_depth
                        read_depth + n     <= max_read_depth
 ... execute ...
 TO_HOST_PENDING ─────► RDMA WRITE + SEND
 pending_rdma_write_queue
                        send_depth + n + 1 <= max_send_depth
```

Only a FIFO head may advance (`nvmf_rdma_request_process`, :2006).

- `max_send_depth = min(2 × max_queue_depth, max_send_wr)` (:1032).
- `max_read_depth = min(max_queue_depth, device max_qp_init_rd_atom,
  host initiator_depth)` (`nvmf_rdma_connect`, :1286–1327).
- Gates at :2142 (read) and :2294 (write). Charges in
  `request_transfer_in` (:1118) and `request_transfer_out` (:1183).
  Completions subtract (:4381–4607).
- The iobuf FIFO is shared by all qpairs in a poll group; the WR FIFOs
  are per qpair.

## ioutgt-nvme::rdma

```text
 RECV ─► claim_tag()
          │ None                        │ Some(tag)
          ▼                             ▼
   parked.push_back              host data in?
   (fatal if > nslots)            │ no ─► submit to slot
          ▲                       │ yes ─► try_lease()
          │                       │         │ ok ─► RDMA READ
          │                       │         └ full ─► pool_wait
 CommandFlow::flush, after each CQ poll:
   1. retry pool_wait, front only (leases freed)
   2. un-park `parked`, oldest first (tags freed)
```

- **Tags** (`82a6d00`): like nvmet's wait list. Needed because the
  response SEND frees the host's SQ slot before the target reaps the
  SEND completion and frees the tag.
- **Buffers** (`5cdf71e`): write data must land in the registered pool
  (it is the RDMA READ target), so writes use `try_lease` +
  `pool_wait`, like SPDK's `pending_buf_queue`. Reads use the shared
  `lease_await` (`ioutgt/src/engine/slotq.rs`).
- **Send WRs**: no runtime credit. `build_conn_resources` sizes the SQ
  for the worst case: `sq_wrs = clamp(2 × pool_grains + sqsize + 16,
  2 × sqsize + 8, 16384)`. Each data WR covers at least one 4 KiB
  grain, so live READs and live WRITEs are each ≤ grains, plus one
  SEND per slot. The 16384 clamp bites only for pools above ~32 MiB.
  A failed post is fatal.
- **READ depth**: no counter. CM accept advertises `initiator_depth` =
  the QP's `max_rd_atomic` (`6558c66`); the HCA holds READs beyond it.

An older version of this note proposed a send credit sized **below** the
queue depth, to avoid congestion. That is not needed: the "64k
congestion wedge" was not congestion (see
[`rdma-64k-congestion-wedge.md`](rdma-64k-congestion-wedge.md) §2 and §4).

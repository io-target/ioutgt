# ioutgt vs Linux kernel nvmet — design comparison

This file maps ioutgt's design onto kernel nvmet, subsystem by subsystem:
what each side does, and why ioutgt differs. For *what is missing* and
*where ioutgt is ahead*, ranked, see
[`nvmet-gap-analysis.md`](nvmet-gap-analysis.md).

- **nvmet source:** `drivers/nvme/target/` (`core.c`, `tcp.c`, `rdma.c`,
  `admin-cmd.c`, `fabrics-cmd.c`, `discovery.c`, `io-cmd-bdev.c`,
  `io-cmd-file.c`, `nvmet.h`), checked against v7.4-rc2. References name
  functions, not line numbers.
- **ioutgt source:** `crates/` on `main` at `e12c64b` (2026-08-30).
- **Performance:** head-to-head real-wire numbers against nvmet are the
  [`README.md`](../README.md#performance) tables (method:
  [`benchmark-plan.md`](benchmark-plan.md)); internal A/B numbers
  are in [`perf-notes.md`](perf-notes.md).

---

## 1. Command lifecycle and request tracking

| Aspect | nvmet | ioutgt |
|---|---|---|
| Per-command state | `struct nvmet_req` inside `nvmet_tcp_cmd`; `nvmet_tcp_alloc_cmds` preallocates `2 × sqsize` per queue | `Slot<Sqe>` array sized from the negotiated sqsize, preallocated at queue install |
| Execution model | explicit state machine, driven from work-queue context | one persistent async task per tag: await command → dispatch → complete |
| Flow | `nvmet_req_init` → `req->execute()` → `nvmet_req_complete` | `claim_tag`/`submit` → `await_command` → `dispatch::execute` → `begin_respond` + push `SendWork` |
| CID handling | lookup by command index | TCP transfer tag = slot index; the host CID is stored and echoed, never looked up |
| SQ head | `nvmet_update_sq_head`: `try_cmpxchg` loop | plain `Cell<u16>` |
| Completions to send side | lock-free `llist` (`resp_list`) | queue-local `SendList<SendWork>` |
| Teardown guard | `percpu_ref` per SQ (`nvmet_sq_init`) | executing-slot counter and a drain loop |

**Why the difference.** nvmet's atomics exist because the executor and
the transport can run on different CPUs. ioutgt pins a whole queue to one
thread, so the same invariants hold with no atomics.

**Trade-off.** The data path reads as straight-line async Rust: R2T, AER
parking and backend waits are each one `.await`. Cancellation safety lives
in one place (the reactor's orphan protocol). The cost: a suspended task
is opaque. nvmet can dump `cmd->state` per command; ioutgt can only infer
stuck commands from slot-state counters.

## 2. Transport: receive and send

| Aspect | nvmet (`tcp.c`) | ioutgt (`ioutgt-nvme::tcp`) |
|---|---|---|
| Driver | socket callbacks queue `io_work` on `queue_cpu()` = `sk->sk_incoming_cpu` (`nvmet_tcp_wq`) | io_uring completions on a pinned queue thread |
| Batching | budget loop in `nvmet_tcp_io_work`: recv 8, send 8, total 64 per wakeup | drain *all* pending responses/R2Ts into one gather `sendmsg`; park once per batch |
| Wire states | recv {PDU, DATA, DDGST}; send {DATA_PDU, DATA, R2T, DDGST, RESPONSE} | same state machines, on purpose |
| Receive buffering | per-command bounded `kernel_recvmsg` into the command's SG list | one 64 KiB connection buffer feeding the sans-IO decoder; large H2C tails recv straight into the slot (`MSG_WAITALL`) |
| Write payload copies | none beyond the one socket → SG copy | same for large H2C tails; in-capsule data and buffered prefixes copy once more (unless `--recv-buf-mb` keeps them in ring memory) |
| Read payload send | `sock_sendmsg` with `MSG_SPLICE_PAGES`: pages by reference, no copy | default `sendmsg` copies the slot into the socket; `--send-zc` (`SENDMSG_ZC`) sends by reference when the batch averages ≥ 12 KiB (`DEFAULT_ZC_MIN_BYTES`) |
| MAXH2CDATA (ICResp) | `NVMET_TCP_MAXH2CDATA` = `0x400000` (4 MiB; the source comment says "16M") | 16 MiB (`MAX_H2C_DATA`) |
| In-capsule data (IOCCSZ) | `NVMET_TCP_DEF_INLINE_DATA_SIZE` = 4 pages (16 KiB) | 16 KiB TCP, 4 KiB RDMA (`INLINE_DATA_SIZE`, `RDMA_INLINE_DATA_SIZE`) |
| R2T | one R2T for the whole remainder (`nvmet_setup_r2t_pdu`) | same; MAXR2T is stored but unused |
| DDGST mismatch | `nvmet_tcp_try_recv_ddgst` sets `CMD_SEQ_ERROR`, returns `-EPROTO`: fatal controller error (`nvmet_ctrl_fatal_error`), the whole controller goes; CQE never sent | command fails with `DATA_XFER_ERROR`, connection stays (`recv.rs`) |
| Protocol errors | never sends C2HTermReq, never parses H2CTermReq; `nvmet_tcp_socket_error` → socket shutdown or `nvmet_ctrl_fatal_error` | C2HTermReq with typed FES codes; H2CTermReq is logged, then the connection closes |
| No free command slot | `nvmet_tcp_get_cmd` fails → `-ENOMEM` → connection error | recv parks until a tag frees (TCP backpressure), never terminates (`handle_capsule_cmd`) |

**Why batching differs.** Both designs amortize wakeups. nvmet caps how
much work it does per wakeup; ioutgt caps how often it sleeps. Submission
batching comes for free: SQEs pile up while tasks run, and one
`io_uring_enter` flushes them all. The M9 change from one send op per
response to one per batch is in [`perf-notes.md`](perf-notes.md).

**`--send-zc` side effects.** A payload slot is reused only after the
kernel's notification CQE (roughly the host's ACK). Small batches stay on
the copy path, because the per-send IOMMU map costs more than the copy.

**RDMA in brief** (details: [`nvme-rdma.md`](nvme-rdma.md)). Both targets use one
keyed SGL per command (`msdbd = 1`), advertise one page of in-capsule
data, and reply with `SEND_WITH_INV` when the host asks. nvmet-rdma
offers SRQ (`use_srq`) and PI; ioutgt offers neither, but has an
adaptive busy-poll mode (`--poll`).

## 3. Fabrics connect and controller model

| Aspect | nvmet | ioutgt |
|---|---|---|
| Who reads Connect | the queue's own `io_work`, on whatever CPU the socket lands | control thread (plain Tokio) does ICReq and reads Connect, then routes the socket by qid; Connect replays as the queue's first command |
| Queue → CPU | dynamic, follows `sk_incoming_cpu` | fixed: qid 0 → admin thread, qid n → IO thread `(n-1) % N`, pinned by `spread_cpus` |
| Controller lifetime | `nvmet_ctrl` (kref) on `subsys->ctrls` | lives and dies with the admin-queue connection; a mutex registry (control-plane rate) maps cntlid → identity |
| Host ACL | `nvmet_host_allowed`: `allow_any_host` or a linked host | `Subsystem::admits`: `allow_any_host` or listed in `allowed_hosts`, else `CONNECT_INVALID_HOST`; nvmetcli config denies unless listed |
| CAP | `nvmet_init_cap`: CSS NVM (bit 37) + multi-CSS (bit 43), TO = 15 (7.5 s), MQES = max_queue_size − 1 (1023 on TCP), no CQR | `RegisterState::new`: MQES 255, CQR set, TO = 30 (15 s), no CSS bits |
| VS / VER | `NVMET_DEFAULT_VS` = 2.1.0 | 1.3.0 |
| CC write | `nvmet_update_cc`; enable checks IOSQES/IOCQES/MPS/AMS/CSS (`nvmet_start_ctrl`) and sets CFS on bad values | `write_cc`: EN/SHN state only, no field checks |
| CC.SHN | `nvmet_clear_ctrl` clears RDY and CC, sets SHST_CMPLT; queues stay ("XXX: tear down queues?") | sets SHST_COMPLETE; RDY and queues stay |
| Keep-alive | delayed work, fires `nvmet_ctrl_fatal_error` ~1 × KATO after the last Keep Alive | the admin queue's liveness tick (`ioutgt-nvme/src/liveness.rs`, run from a ring timer on TCP and the reap-loop backstop on RDMA) closes it after 2 × KATO + one tick of silence; the KATO is granted in whole seconds, rounded up, as nvmet does (`DIV_ROUND_UP` at Connect and Set Features); after Set Features KATO, silence counts only from 5 s (one maximum tick) after the change, so IO ticks asleep on the old interval can report first |
| TBKAS | `ctrl->reset_tbkas` set by any command on any queue (`nvmet_req_init`) | every IO queue's liveness tick publishes "saw traffic" to the controller's shared `Liveness` once per tick, never per command; advertised on every NVM controller, TCP and RDMA, as nvmet does |
| KAS | `NVMET_KAS` = 10 (1 s) | 100 (10 s) |

**Why a control-thread hop.** ioutgt learns the qid before the socket
reaches a queue thread. So admin queues never occupy IO threads, and
qid → core mapping is deterministic, matching the host's per-CPU queue
placement. The cost: the control thread serializes connects. That rate is
irrelevant for storage (hundreds of connections), but nvmet accepts fully
distributed.

## 4. Admin commands, discovery, async events

Both serve the same core admin surface. ioutgt copies nvmet's values
where the host depends on them (SQES/CQES 0x66/0x44, AERL 3, IOCCSZ from
the inline size). Two fields were found the hard way:

- **OAES must include NS_ATTR.** The host masks its AEC against OAES;
  without the bit it never enables namespace-change notices.
- **subnqn is NUL-terminated**, not space-padded.

| Aspect | nvmet | ioutgt |
|---|---|---|
| AERs | up to `NVMET_ASYNC_EVENTS` = 4, else `ASYNC_LIMIT`; failed by `nvmet_async_events_failall` at SQ teardown | parked futures inside slot tasks; `ConnCtx::close` resolves them at teardown (forgetting this once leaked memory per disconnect, caught by the M8 RSS gate) |
| Namespace change | `nvmet_ns_changed` → NS_ATTR AEN + changed-NS list | `CtrlEvent::NsChanged{subsys}` filtered at delivery (`ConnCtx::deliver`) → `fire_ns_changed` → one coalesced NS_ATTR notice, only for the edited subsystem's controllers (discovery skipped) |
| Changed-NS log | real list, 0xFFFFFFFF on overflow; RAE honoured (`nvmet_clear_aen_bit`) | always the 0xFFFFFFFF "rescan all" sentinel, cleared on read; RAE ignored |
| Other logs | real error log (128 slots), SMART from `part_stat`, CMD_EFFECTS, ANA, … | ERROR / SMART / FW_SLOT zero-filled |
| Discovery log | `nvmet_execute_disc_get_log_page`, LPO windowed, live `nvmet_genctr` | LPO windowed; static `genctr` 1 |
| Multipath | CMIC = MULTI_PORT \| MULTI_CTRL \| ANA; NMIC shared | CMIC = MULTI_CTRL (bit 1); NMIC shared; no ANA |

**Multipath without ANA.** CMIC bit 1 makes the Linux host build one
namespace head per namespace (`nvme_mpath_alloc_disk`) with a path device
per controller (`/dev/nvmeXcYnZ`). The CNS 0x03 UUID gives the head its
identity. ioutgt serves no ANA log page, so the host runs plain multipath
and treats every path as optimized.

## 5. IO backends

| Aspect | nvmet | ioutgt |
|---|---|---|
| Structure | two backends: `io-cmd-bdev.c` (bios), `io-cmd-file.c` (kiocbs + `buffered_io_wq`) | one `Backend` trait (async fn, enum-dispatched, no per-IO boxing): null, memory (lazy 2 MiB chunks), file |
| bdev vs file | different machinery | one `FileBackend`; only the geometry probe differs (`st_size` vs `BLKGETSIZE64`) |
| Request split | bios the block layer may split and parallelize | one ring op per command region; short transfers resume |
| FUA | `REQ_FUA` (bdev) / `IOCB_DSYNC` (file) | write, then flush (one extra round trip) |
| Flush | `REQ_PREFLUSH`, no-op if `!bdev_write_cache` (bdev); `vfs_fsync` (file) | `fsync` through the ring |
| Discard (DSM AD) | `__blkdev_issue_discard` (bdev); `PUNCH_HOLE` (file) | `BLOCK_URING_CMD_DISCARD` (bdev, Linux ≥ 6.12); `PUNCH_HOLE` (file). `EOPNOTSUPP`/`EBUSY` = hint declined, success; other errors surface |
| Write Zeroes | `__blkdev_issue_zeroout` (bdev); `ZERO_RANGE` (file) | bdev: `ZERO_RANGE` (→ `blkdev_issue_zeroout`), then zero writes; file: `ZERO_RANGE` → `PUNCH_HOLE` → zero writes; only `EOPNOTSUPP` advances |
| Status mapping | `blk_to_nvme_status` | `io::nvme_status`, same codes |

**Direct IO.** Both default to direct IO. nvmet splits it by backend
through the per-namespace `buffered_io` attribute (default `false`): a
bdev namespace submits bios below the page cache, so it has no buffered
mode at all; a file namespace opens `O_DIRECT` unless `buffered_io` is
set. `buffered_io=1` on a bdev makes `nvmet_bdev_ns_enable` return
`-ENOTBLK`, so nvmet falls back to the file backend over the bdev.
ioutgt keeps default-direct but has no buffered opt-in. It goes buffered
(`RWF_DONTCACHE`, then plain) only when the store refuses `O_DIRECT`
(e.g. tmpfs), or, with the recv ring on, when `statx STATX_DIOALIGN`
reports a memory alignment coarser than 4 bytes. `FileBackend::is_direct`
shows the mode in effect. Check it when you set up A/B benchmarks.

**LBA size.** Both probe it from the store, floored at 512 B:

| Store | nvmet | ioutgt |
|---|---|---|
| Block device | `bdev_logical_block_size()`, uncapped | `BLKSSZGET`, uncapped |
| File | inode `i_blkbits`, capped at 4 KiB | `statx` DIO offset alignment (else `st_blksize`, e.g. btrfs), capped at 4 KiB |
| Memory / null | — | 512 B |

ioutgt's file rule follows the real O_DIRECT limit. A file on a 512e disk
stays at 512 B, where nvmet advertises the filesystem's 4 KiB block.

**Topology.** For block devices both fill Identify Namespace the way
`nvmet_bdev_set_limits` does: NSFEAT atomics + OPTPERF, NAWUN/NAWUPF/NACWU
from the physical block, NPWG/NPWA from `io_min`, NPDG/NPDA from the
discard granularity, NOWS from `io_opt`. ioutgt reads them with
`BLKPBSZGET`/`BLKIOMIN`/`BLKIOOPT` and sysfs `discard_granularity`
(`Backend::topology`). Files and memory advertise none, like nvmet's file
backend. So a 512e drive's 4 KiB physical block reaches the host's
`physical_block_size` and `io_min`.

**Safety.** Slot buffers are page-aligned for O_DIRECT. Teardown waits for
executing slots, because the kernel may still DMA into slot memory. If a
backend op wedges, teardown leaks the queue on purpose instead of risking
a use-after-free.

**Tests.** The bdev path (LBA probe, discard, write zeroes) is gated in
the VM on a loop device at 512 B and 4096 B sectors
(`ioutgt-nvme/testing/vmtest/ioutgt_bdev_discard.sh`); topology on a scsi_debug 512e
disk (`ioutgt-nvme/testing/vmtest/ioutgt_bdev_topology.sh`).

## 6. Threading and synchronization

| Aspect | nvmet | ioutgt |
|---|---|---|
| Execution | per-queue `io_work` on the shared `nvmet_tcp_wq`; file IO may hop to `buffered_io_wq` | each queue pinned to one OS thread, which may serve several queues: Tokio current-thread runtime + `LocalSet`, one `SINGLE_ISSUER \| DEFER_TASKRUN` ring, no Tokio IO/time driver; `io_uring_enter` is the park |
| Cross-context sync | `percpu_ref`, `cmpxchg`, `llist`, RCU | mailboxes only (mutex queue + eventfd doorbell, control-plane rate); `!Send` handles make other paths compile errors |
| Namespace lookup | `xa_load` under RCU + `percpu_ref_tryget_live_rcu` per command (`nvmet_req_find_ns`) | versioned table: one atomic generation load per command (`NsCache`) |
| Subsystem ↔ threads | `nvmet_subsys` has no thread or workqueue of its own | same: one per-port pool (1 admin + N IO threads, `build_pool`), lazy start, idle teardown after 30 s; the subsystem is resolved per connection from Connect's `subsysnqn` |

**Placement, not granularity, is the difference.** Two controllers on
different subsystems of one port can share an IO thread on both targets.
nvmet steers `io_work` to the socket's RX CPU at run time; ioutgt pins
with `spread_cpus` and hashes qid → thread.

**Trade-off.** "No locks on the hot path" is checked by the compiler, and
CPU accounting is exact: a queue's cycles are its thread's cycles. But
queues that share a thread share its CPU: one busy or slow queue delays
the others, where nvmet's workqueue would spread them. The
`DEFER_TASKRUN` park hook is the most safety-critical code; it has a 1 s
backstop against missed wakeups (`reactor.rs`).

## 7. Configuration and control plane

| Aspect | nvmet | ioutgt |
|---|---|---|
| Format | configfs (mkdir/echo/symlink); nvmetcli wraps it | nvmetcli JSON as the only config format (`ioutgt-nvme/src/nvmet.rs`); validated before any thread starts |
| Runtime changes | ports, subsystems, links, hosts, namespaces, ANA groups, referrals — all live | namespaces only: Unix-socket JSON API `ADD_NAMESPACE` / `REMOVE_NAMESPACE` / `LIST_NAMESPACE`, plus `LIST_CONTROLLER` and `GET_STATS` |
| Namespace-change AEN | `nvmet_ns_changed` | the API sends a typed `CtrlEvent::NsChanged` to the edited subsystem's controllers only (as nvmet does); a Linux host sees a hot-added namespace without reconnecting |
| Ignored nvmetcli attrs | — | `param`, `ana_groups`, `referrals`, PI and cntlid tuning are accepted and ignored |
| Stats | debugfs state only | `GET_STATS`: per-queue command/byte/error counters per thread, plus RDMA WR stats |

## 8. Error handling and teardown

| Aspect | nvmet | ioutgt |
|---|---|---|
| Bad PDU | socket shutdown or `nvmet_ctrl_fatal_error` | C2HTermReq with a spec FES code; the hardening suite (`tests/hardening.rs`) asserts the code and that the target stays healthy. The close after it is a FIN; only a host that has not let the send path finish 1 s later is aborted (RST, like nvmet's `sock_no_linger()`), which can drop a TermReq it had not read yet |
| KA expiry | `nvmet_ctrl_fatal_error`: CSTS.CFS, then `ops->delete_ctrl` kills every queue of the controller | the admin queue closes and marks the controller's `Liveness` gone; every IO queue follows it: on TCP at its next liveness tick (within its interval, KATO/2 clamped to 0.5–5 s; 5 s at KATO 0), on RDMA at its next backstop (≤ 1 s); the controller leaves the registry after the admin queue's drain. No CSTS.CFS |
| Slot-lifecycle violation (internal target fault) | `nvmet_tcp_fatal_error()` / socket shutdown; no term PDU for internal errors | `SlotArray` poisons itself; the connection closes with an `error!` log and no C2HTermReq (NVMe/TCP defines no FES for a target-internal fault). TCP shuts the socket down immediately via the poison hook; RDMA notices at its next completion, response or backstop tick (≤ 1 s) |
| Teardown | `percpu_ref` kill + drain | `close()` (resolve AERs; admin: mark the controller gone) → drain executing slots → abort tasks → `retire()` (registry removal, admin only); the reactor reclaims orphaned ops on their terminal CQEs. A connection future dropped mid-flight leaks its queue but abandons the controller (marked gone, removed if the registry lock is free). Reads still waiting for buffer-pool pages when teardown starts complete with `ABORT_QUEUE` (0x8, retryable) instead of holding the drain; nvmet never parks on a buffer, so it has no counterpart, and a host sees the status only if the target began the teardown while its send path still worked |
| Connect sqsize too big | `CONNECT_INVALID_PARAM` | TCP: connection closed during handshake, no Connect response; RDMA: clamped in the CM reply |

M8 ran the whole workspace under AddressSanitizer clean. The open error
gaps are ranked in [`nvmet-gap-analysis.md`](nvmet-gap-analysis.md)
(rank 3).

## 9. Target object model: ports, subsystems, controllers

Both targets use the nouns the NVMe-oF spec fixes:

- **port** — a listening address;
- **subsystem** — an NQN-named set of namespaces plus a host ACL;
- **namespace** — an NSID bound to storage;
- **controller** — one host's live session with a subsystem, created by an
  admin-queue Connect and gone with that connection.

Ports, subsystems and namespaces come from config and outlive
connections; only controllers are dynamic. The difference is how each
target stores the links between them. (§3 covers the Connect flow.)

| Aspect | nvmet | ioutgt |
|---|---|---|
| Graph | global, mutable configfs tree | flattened at startup, split per process |
| Port ↔ subsystem link | symlink `ports/<id>/subsystems/<nqn>` (`nvmet_port_subsys_allow_link`), live | the JSON `ports[].subsystems` list; `build_port` freezes it into `PortConfig`: an immutable NQN → `Arc<Subsystem>` map, read-only on every queue thread |
| Multiple ports | one kernel, many ports | one process per port (`ioutgt::harness::fork_per_port`) |
| Hosts | `nvmet_host` objects symlinked into `allowed_hosts` | plain strings in `allowed_hosts` |
| Subsystem | config object with a `ctrls` list | immutable identity (NQN, serial, model, ACL) around one mutable part: the versioned namespace table |
| Controller | one kref-counted `nvmet_ctrl` | three pieces split by which thread sees them (diagram) |
| cntlid | `ida_alloc_range(cntlid_min, cntlid_max)` per subsystem | a disjoint slice per port process, so two paths to one subsystem never share a cntlid (Linux hosts reject duplicates: `nvme_validate_cntlid`) |
| Discovery | real subsystem object `nvmet_disc_subsys` | a flag plus `Option<Arc<Subsystem>>` in `AdminState` |

```text
port --exports--> subsystem --contains--> namespace --backs--> backend
  |                   ^
  | admin Connect:    | Arc<Subsystem>, bound per connection
  | resolve NQN,      |
  v admits(), cntlid  |
controller -----------+
  +- Registry[cntlid]  hostnqn, queues        (all threads, mutex)
  |    +- Liveness     KATO, traffic, gone    (Arc held by every queue)
  +- AdminState        CC/CSTS, AERs          (the qid-0 connection)
  +- IoState x N       NsCache                (one per IO connection)
```

The `Registry` (`ioutgt-nvme/src/registry.rs`) is the cross-thread
record. It runs at control-plane rate, so a mutex is fine, and it names
the subsystem by NQN string to stay protocol-neutral. `AdminState` and
`IoState` live in `ConnCtx` (`ioutgt-nvme/src/dispatch.rs`) as plain
`Cell`/`RefCell` state on their own thread, plus a clone of the
controller's `Liveness` (relaxed atomics, touched on the control and
timer paths only, never per command). No cross-thread teardown command
exists (the mailbox rule): an IO queue ends when its own liveness tick
reads the controller's `Liveness` as gone; see §8.

**Benefits.** Connect resolves the subsystem with a lock-free read of a
frozen map. The `Arc` graph is acyclic and its long-lived nodes are
immutable, so there is no port/subsystem/controller teardown ordering
problem; nvmet needs kref and `percpu_ref` for that. A process per port
makes port isolation an OS guarantee.

**Costs.** No live re-export: changing a port's subsystem set means
restarting that port's process. A subsystem on several ports is
duplicated state. Its identity stays consistent only because every copy
comes from the same config (deterministic namespace UUIDs), and a runtime
namespace add must be sent to each port's control socket.

**Simplifications considered.** `max_qid` moved from `Subsystem` to
`PortConfig` (it was always the port's IO-thread count). Discovery stays
a flag: a namespace-less `Subsystem` would remove some branches, but
discovery's Identify and log-page behavior differ enough that the flag is
smaller. The three subsystem forms (serde shape → `SubsystemConfig` →
`Subsystem`) are kept: each conversion is the one place its invariants
are enforced.

---

## Summary: what ioutgt does differently on purpose

1. **Task per tag, not a state machine.** NVMe's bounded CID space turns
   "one async task per request" into a preallocation strategy. This is
   the project's central bet.
2. **No CID lookup.** TTAG = slot index; the CID is data, not a key.
3. **Park-driven batching, not budget loops.** Submission and send
   batching both fall out of the runtime's idle hook.
4. **One backend where the kernel needs two.** Userspace O_DIRECT erases
   most of the bdev/file split.
5. **Generation-cached namespace tables, not RCU + a refcount.** One
   atomic load per command.
6. **A startup-frozen object graph, not live configfs.** Runtime change is
   limited to the namespace table and the controller registry.

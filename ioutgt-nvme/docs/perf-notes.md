# Performance notes

A log of measured optimizations and investigations, oldest first. Each
change was measured on its own and kept only if it won. Numbers are
historical: they hold for the commit and rig named, not for today's
code.

## Summary

| Date | Change / question | Effect | Status |
|---|---|---|---|
| 06-10 | Batched send: one send op per drain (`96201d2`) | 4K QD32×4 reads 121K → 506K IOPS; **4.2×** overall | kept (now `StreamSender`) |
| 06-10 | Zero-alloc send staging (recycled buffers) | +8% at QD32×4 and 128K | superseded by gather send |
| 06-10 | Op entries inline their first CQE | no allocation for single-shot ops | kept (`op.rs`: `first` + `overflow`) |
| 06-11 | Gather send, staging copy removed (`2a6bdce`) | 128K reads **+22% BW, −21% CPU/IOP**; 4K −3..5% | kept |
| 06-11 | Inline payloads ≤ 16K into the arena (prototype) | 4K back to staging parity | not landed (optional) |
| 06-11 | Direct-to-slot H2C recv, ≥ 16 KiB (`10e3995`) | 128K writes **−44% cycles/IOP**, +15..29% IOPS | kept |
| 06-12 | Per-thread stats counters | no measurable cost | kept |
| 06-12 | `--send-zc` on loopback | 4K −6.6%, 128K −29% | kept, opt-in, default off |
| 06-12 | Drop the 16 KiB ZC threshold (`6a2a46b`) | 4K qd1 p50 +≈5 µs | reversed: size gate `3c7f3c5` |
| 06-16 | Why ioutgt trails nvmet on loopback C2HData | `init_on_alloc` page zeroing, loopback only | refuted as an ioutgt defect |
| 06-16 | DRAM traffic, copy vs ZC, real NIC | ZC −37% DRAM bytes per IO byte | method kept |
| 06-17 | Why small-IO ZC loses on a real NIC | per-send IOMMU map (5 maps/IO vs 2) | root cause; avoided for small IO by the ZC size gate (`3c7f3c5`); `b203b79` fixed-buffer ZC, effect not measured |

All dates are 2026.

## Loopback rig (06-10 to 06-12)

`cargo run --release --example loadgen` is a raw NVMe/TCP client on the
sans-IO codec. It pipelines QD per connection and bulk-reads RX. It runs
on loopback against the target, on a 8-core / 16-thread i7-11850H laptop. fio
inside the test VM goes through slirp (user-mode NAT), which saturates
long before the target, so it cannot measure target changes. Rig
pitfalls:

- The client must bulk-read. A byte-at-a-time RX parser costs ~26
  syscalls per op and caps a connection near 40K IOPS. The first
  "target" baseline was really a client limit.
- The harness uses port 14420, because other targets often own 4420.

## 1. Batched send (06-10)

Null backend, 2 IO threads. 4K randread unless noted.

| Step | QD1 ×1 | QD32 ×1 | QD32 ×4 | QD32 ×4 write | 128K QD16 ×4 |
|---|---|---|---|---|---|
| baseline | 50.7K | 85.2K | 121.0K | 215.5K | 5.69 GiB/s |
| + zero-alloc staging | 49.1K | 84.8K | 130.8K | 217.6K | 6.13 GiB/s |
| + batched send | **63.2K** | **202.0K** | **505.6K** | **468.1K** | **6.64 GiB/s** |

At QD32 ×4, p50 fell 1037 → 172 µs and p999 2856 → 452 µs.

**Cause.** The reactor submits SQEs only when the thread parks
(`on_thread_park` → `io_uring_enter`). The send loop awaited each
response send on its own, so every response cost a full
park/enter/reap/wake cycle.

**Fix.** Send SQEs on one socket have no ordering guarantee, so we
cannot pipeline them. Instead, like nvmet's budgeted `io_work`, drain
all ready responses and R2Ts into **one** send op. That is one park per
batch, not one per IO. A short send retries the remainder first.

## 2. Gather send (06-11)

The slot → staging copy became one `SENDMSG` gather per batch: headers
and digests in a small arena, payload iovecs pointing into slot
buffers. Wire bytes are unchanged (golden tests, full interop matrix).
`send_partial` / `send_vectored_partial` were removed.

Memory backend, 4 IO threads, loadgen `--conns 4 --qd 32`, same
machine, baseline = the commit before.

| Config | 4K IOPS (mean, range) | 4K CPU µs/IOP | 128K BW | 128K CPU µs/IOP | 128K p50 |
|---|---|---|---|---|---|
| staging | 392K (382–403K) | 6.1–6.9 | 7.73 GiB/s | 55.9 | 1938 µs |
| gather | 378K (355–405K) | 6.7–7.2 | **9.47 GiB/s** | **44.0** | **1559 µs** |

BW is loadgen's own figure over its measured time (~9.8 s). One early
pair (445K / 408K) ran in a quiet period and is left out.

**4K cost, root-caused** (null backend, 2 threads, utime/stime split):
gather cuts user CPU per op ~5% (the staging `__memmove`, 13.5% of
target CPU, is gone) but adds ~4.6% kernel CPU per op. Kernel time is
~85% of the per-op budget, so 4K loses a few percent. A prototype that
inlined payloads ≤ 16K into the arena restored 4K parity and kept the
large-read win (+13% at 128K qd16×2). So the cost is the kernel's
multi-segment `ITER_IOVEC` walk (3 segments per small response), not the
`SENDMSG` opcode.

**Verdict:** keep gather. If small-IO CPU ever matters, inline small
payloads (arena ≈ sqsize × (64 + threshold)); a one-entry batch could
use plain `SEND`.

Digests: loadgen does not negotiate them. The interop fio matrix covers
digests functionally. For an ioutgt-vs-nvmet digest A/B, the two-target
drivers take `HDGST=1` / `DDGST=1` (`ioutgt-nvme/testing/common/common.sh`).

## 3. Direct-to-slot H2C recv (06-11)

An H2C payload tail with `remaining >= H2C_DIRECT_MIN` (16 KiB,
`ioutgt-nvme/src/tcp/recv.rs`) is received straight into the slot with
`MSG_WAITALL`. In-capsule data and buffered prefixes keep the copy path.

Null backend, 4 IO threads, digests off, loadgen `--rw randwrite --bs
131072`, 10 s × 3, medians. ON = `10e3995` (the old note cited
`316288a`, a pre-rebase SHA). OFF = same with `H2C_DIRECT_MIN =
u32::MAX`. CPU from `perf stat -p <target>`, middle 8 s. Shared dev box
(load ~2).

| Config | 128K ×1 IOPS | cycles/IOP | 128K ×4 IOPS (BW) | cycles/IOP | insns/IOP |
|---|---|---|---|---|---|
| copy | 25.7K | 86.6K | 56.9K (6.9 GiB/s) | 109.8K | ~178K |
| direct | **29.5K** | **47.8K** | **73.4K (9.0 GiB/s)** | **61.4K** | **~92K** |

- p50 at 128K ×1: ~1110 → ~590 µs. 4K read and write: flat.
- Instructions/IOP halve, so the win is more than the copy: the copy
  path re-arms the 64 KiB recv 2–3 times per 128 KiB payload; direct
  parks once.
- Gates: workspace + ASAN, the 9-test `io_direct_recv` matrix, and
  `IOUTGT_BACKEND=file ioutgt-nvme/testing/run_interop.sh ioutgt_fio` (128 KiB R2T
  writes through the kernel host).

**Verdict:** keep, threshold 16 KiB.

## 4. Stats counters (06-12)

`Cell<u64>` adds on the owning thread (GET_STATS `threads`, `ioutgt
stat`). Null backend, 4 threads, 4K randread conns=4 qd=32, 3
interleaved reps: 409.4K (393–416K) without vs 408.1K (408–410K) with.
p50 ~172 µs both. Within noise.

## 5. `--send-zc` on loopback (06-12)

An earlier table here (−4% / −61%) was **invalid**: queues were wedging
on ENOMEM from ZC page-pin accounting. Field symptom: ~27 s IO hangs
under `t/io_uring` until the host's 30 s timeout reset the controller.
Fixed the same day. Corrected A/B, memory backend, 4 threads, conns=4
qd=32, default 8 MiB `ulimit -l`:

| Workload | Baseline | `--send-zc` | Δ |
|---|---|---|---|
| 4K randread | 378.3K IOPS, p50 184 µs | 353.3K, p50 201 µs | −6.6% |
| 128K read | 10140 MiB/s, p50 1489 µs | 7215 MiB/s, p50 1911 µs | −29% |

- Loopback always copies (`zc_copied == zc_batches`). ZC adds page
  pinning, a second CQE, and notification-gated tag reuse on top.
- **`RLIMIT_MEMLOCK` binds.** ZC pins count against the per-user limit,
  shared by all connections. ~29% of batches hit ENOMEM and fell back
  to copy. Raise `ulimit -l` (or systemd `LimitMEMLOCK`) for any real
  ZC test.
- These runs had a 16 KiB per-batch ZC threshold. `6a2a46b` dropped it;
  a spot check then showed 4K qd1 p50 15.8 → 20.4 µs. **Later:**
  `3c7f3c5` (06-28) added a size gate. A batch whose average payload is
  below `IOUTGT_ZC_MIN_BYTES` (default 12288) is copied. See §8.

**Verdict:** `--send-zc` stays opt-in.

## 6. Loopback C2HData gap vs nvmet: `init_on_alloc` (06-16)

Report: two namespaces, same config (one Samsung 9100 PRO each, 16 IO
threads × qd128), one on ioutgt and one on nvmet, `t/io_uring -p0
-b65536`. ioutgt reached 1/2–1/3 of nvmet. `--send-zc` did not help.

Reproduced on an AMD Zen4 box, kernel 7.1.0, bdev backends, one fio
thread on one CPU, so one NVMe/TCP queue and one io-thread:

| Config | IOPS | BW | Where io-thread CPU goes |
|---|---|---|---|
| nvmet | 64.6K | 4.04 GiB/s | `skb_splice_from_iter` ~1%, no zeroing |
| ioutgt copy | 35K | 2.2 GiB/s | **50% `kernel_init_pages`** ← `skb_page_frag_refill` ← `tcp_sendmsg` |
| ioutgt `--send-zc` | 18.5K | 1.15 GiB/s | **37% `kernel_init_pages`** ← `skb_copy_ubufs` (loopback RX) |

The ioutgt io-thread is at ~90% of a core; it is the limit.

```text
 copy path, loopback:
  tcp_sendmsg ─► copy into sk_frag page ─► skb on LOCAL rx queue
                                           (holds the page until the
                                            host kworker reads it)
  next send: frag still busy ─► refill ─► init_on_alloc zeroes page
                                          ─► copy overwrites it
 ZC path, loopback:
  pinned user pages ─► RX side must skb_copy_ubufs() into new
                       (zeroed) pages ─► copy moved TX→RX, plus pin cost
 nvmet:
  MSG_SPLICE_PAGES donates bio pages by refcount ─► no alloc, no copy
```

ioutgt cannot use `MSG_SPLICE_PAGES`: its payload buffers are reused
preallocated slots, which need a TX-completion signal that splice does
not give (see [`nvme-tcp.md`](nvme-tcp.md)).

On a real NIC the gap disappears (the reporter's real-NIC A/B showed
none): DMA completion frees the frag in µs, so it is reused, and both
targets hit the wire limit (~1.1 GiB/s on that 10GbE rig).

**Verdict:** a loopback artifact, not an ioutgt defect. Do not tune for
loopback C2HData. To measure the artifact, boot with
`init_on_alloc=0` (not run).

## 7. Measuring DRAM traffic on AMD Zen4 (06-16)

The send-path copy (slot → skb, `_copy_from_iter`) is one DRAM read and
one DRAM write per byte. ZC removes it, so DRAM counters show whether
ZC works.

**Method 1, `amd_umc` (preferred).** Each memory-controller channel
counts CAS commands; one CAS = 64 B. There is one `amd_umc_N` PMU per
*active* channel, so summing all of them is complete.

```sh
ls -d /sys/bus/event_source/devices/amd_umc_*
EV=$(for p in /sys/bus/event_source/devices/amd_umc_*; do n=$(basename "$p")
       printf '%s/umc_cas_cmd.rd/,%s/umc_cas_cmd.wr/,' "$n" "$n"; done | sed 's/,$//')
perf stat -a -e "$EV" -- sleep 8 2>perf.txt      # note: .rd/.wr, dots
rd=$(grep umc_cas_cmd.rd perf.txt | awk '{gsub(/,/,"",$1); s+=$1} END{print s}')
wr=$(grep umc_cas_cmd.wr perf.txt | awk '{gsub(/,/,"",$1); s+=$1} END{print s}')
awk -v r=$rd -v w=$wr 'BEGIN{printf "DRAM rd %.1f wr %.1f GB/s\n", r*64/8/1e9, w*64/8/1e9}'
```

With 2 channels this is 4 events, so no multiplexing. Needs root (or
`perf_event_paranoid <= 0`).

**Method 2, `likwid-perfctr -g MEM -S 8s`: unreliable here.** With the
perf_event backend only `amd_umc_0` returned data, and the Zen4 formula
printed read == write. `ACCESSMODE=direct` does not help: the UMC
counters sit behind DF/PCI, not MSRs.

**Method 3, `amd_df` (cross-check only).** Data-fabric beats are 32 B
each. `local_processor_*` counts socket-local traffic only, and ~4
counters multiplex 24 events. Good for a 2× effect, not absolute GB/s.

```sh
EV=$(perf list | grep -oE 'amd_df/local_processor_(read|write)_data_beats_cs[0-9]+/' | paste -sd,)
perf stat -a -e "$EV" -- sleep 8 2>df.txt
```

**Result, 64K QD128 reads, real NIC, method 1:**

| | copy | `--send-zc` |
|---|---|---|
| IO throughput | 989 MiB/s | 1073 MiB/s |
| DRAM read / write / total | 7.7 / 3.2 / 10.9 GB/s | 5.3 / 2.1 / 7.4 GB/s |
| DRAM bytes per IO byte | ≈ 10.5 | ≈ 6.6 (**−37%**) |

- Normalize by throughput; the runs differ because the copy is itself
  a limit. The saving is mostly on the read side.
- `perf record -g` confirms: copy shows `tcp_sendmsg_locked →
  _copy_from_iter`; ZC shows `skb_zerocopy_iter_stream →
  __zerocopy_sg_from_iter → iov_iter_get_pages2`, and ioutgt cycles
  drop ~24%.
- Pitfalls: loopback always copies; raise `RLIMIT_MEMLOCK` first;
  count only the channels that exist.

## 8. Small-IO `--send-zc` loses on a real NIC: the IOMMU (06-17)

Two-NIC 10GbE rig (bnxt_en), AMD EPYC 9004, kernel 7.1.0, IOMMU in
translated mode (`DMA-FQ`, no `iommu=pt`). `t/io_uring -p0 -b4096`:
send-zc ~170–210K IOPS vs copy ~220–260K (about −20%). It held after the
notification/gather decoupling (`8924f94`). The io-thread was *less*
busy with ZC, so the io-thread was not the limit.

System-wide `perf record -a`, 4K randread:

| | Top self time | CPU in softirq |
|---|---|---|
| copy | `_copy_from_iter` 6.2%; IOMMU minor | 51% |
| ZC | `amdv1_map_range` 5.9% + `iommu_dma_alloc_iova` 5.4% + unmap 5.5% ≈ **16% IOMMU** | 64% |

`kprobe:amdv1_map_range`, count and size:

| | Maps/s | **Maps per IO** | Map sizes |
|---|---|---|---|
| copy | 542K | **~2.15** | mostly 4K, tail at 8K–36K |
| ZC | 1.05M | **~5.05** | 100% 4K |

```text
 copy: responses ─► packed into page_frag (order-3) ─► few, larger maps
 ZC:   each response's own 4K slot page ─► one 4K map per page
       + header page map + backend map of the same slot
```

So small-IO ZC does ~2.3× the IOMMU map/unmap work, much of it in TX
completion softirq. That outweighs the copy it saves. At 128K, ZC wins
(line rate at −35% CPU): one send maps 32 contiguous pages once. Using
`FIXED_BUF` at that time gained only +5%; it removed `get_user_pages`
but not the per-send IOMMU map.

**What landed after this note:**

- `3c7f3c5` (06-28): size gate. Average payload < 12 KiB → copy; larger
  → ZC.
- `b203b79` (06-28): reads ship as one `SEND_ZC | VECTORIZED |
  FIXED_BUF` over the registered pool (the send arena is carved from
  the same buffer). The commit says the kernel reuses the registration,
  so the per-send pin and device map go away. No before/after numbers
  for it are recorded in this repo.
- `3721a20` (06-28): a ZC batch is capped at 1 MiB of payload
  (`ZC_GATHER_CAP`).
- `iommu=pt` A/B: never run. `iommu=pt` (or `amd_iommu=off`) gives
  static identity DMA maps and should remove the per-send map cost for
  small-IO ZC. The cost is a system (IOMMU) effect, not an ioutgt bug.

Details of the current send path: [`nvme-tcp.md`](nvme-tcp.md),
[`stream-sender.md`](../../ioutgt/docs/stream-sender.md).

## Old next-steps list (06-11), status

| Item | Status |
|---|---|
| Inline small payloads into the gather arena | not done |
| Multishot recv + provided-buffer ring | landed opt-in: `--recv-buf-mb`, default off (`5e4b22f`, 06-27) |
| Registered slot buffers + fixed reads/writes for the file backend | landed: the pool is a fixed buffer; backend uses `READV_FIXED`/`WRITEV_FIXED` |
| Evaluate `SEND_ZC` on a real NIC | done: §7, §8 |
| Recv/send budget sweeps | no record |

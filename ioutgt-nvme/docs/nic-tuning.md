# NIC queues, steering, and offloads: background

This note explains the kernel networking knobs that decide which CPU
handles an NVMe/TCP target's packets, and how the repo's tuning helpers
use them. The helpers live in `ioutgt-nvme/testing/common/nic.sh` and run from the
two-NIC drivers (`ioutgt-nvme/testing/two_nic/realwire_{tcp,rdma,spdk}.sh`).
Measurements are in [`perf-notes.md`](perf-notes.md).

## The goal

A modern NIC has many hardware queues. Each queue has its own IRQ on
some CPU. For one flow, we want the NIC queue, its softirq, and the
thread that consumes the data on the **same core and NUMA node**, so no
cache lines and no IPIs cross cores. Most knobs below decide **which
queue a packet uses** and **which CPU processes it**.

```text
            RX                                      TX
 wire ─► NIC classifier ──────► RX queue i       io-thread on CPU C
         (RSS hash | ntuple)    │ IRQ on CPU C'       │ send
                                ▼                     ▼  XPS: CPU C ─► tx-i
                          NAPI/softirq (GRO,     TX queue i
                          TCP rx) on C'          │ completion IRQ on C'
                                │                ▼
                                ▼               wire
                        socket ─► io-thread on CPU C
                                  (C = HT sibling of C', see §5)
```

In the commands below, `$DEV` is the NIC. If the NIC lives in a network
namespace, run `ethtool` and `/sys/class/net` commands inside it
(`ip netns exec $NS …`). `/proc/irq` and `/proc/interrupts` are global:
IRQs are physical, not per namespace.

## 1. Queues and IRQs

**Channels.** A NIC has N RX rings and M TX rings, each with an MSI-X
IRQ. A *channel* is the set of rings that share one IRQ. Most NICs use
**combined** channels: channel i = rx-i + tx-i + one IRQ, so rx-i and
tx-i run on the same CPU. IRQ labels depend on the driver, e.g.
`<dev>-TxRx-<i>` (Intel, bnxt) or `mlx5_comp<i>@pci:<bdf>` (mlx5).

```sh
ethtool -l $DEV                  # max + current channel counts
ethtool -L $DEV combined 16      # set 16 combined channels
ls /sys/class/net/$DEV/queues/   # rx-0.., tx-0..
```

`ethtool -g` shows the ring *size* (descriptors per queue), not the
queue count.

**IRQ affinity.** The IRQ runs the NAPI poll on its CPU. `smp_affinity`
is the requested mask. `effective_affinity` is the CPU the kernel
picked (read-only). The device IRQ is not an IPI.

```sh
grep "$DEV" /proc/interrupts                  # IRQ numbers + labels
echo 4 > /proc/irq/N/smp_affinity_list        # request CPU 4
cat /proc/irq/N/effective_affinity_list       # actual CPU
```

**Managed IRQs.** A driver that allocates vectors with
`PCI_IRQ_AFFINITY` gets kernel-managed IRQs. The kernel spreads them
with `group_cpus_evenly()`. User writes to their affinity fail with
`-EPERM` (`write_irq_affinity()` → `irq_can_set_affinity_usr()`, which
rejects managed IRQs). In mainline this is a storage pattern: NVMe PCI
uses it. Among Ethernet drivers only `wangxun` uses it. mlx5, ice, i40e,
and bnxt IRQs stay user-settable (they may set affinity *hints*, which
are advisory). So on a one-box NVMe/TCP test, the managed IRQs you see
are the NVMe controller's, not the NIC's.

**irqbalance** rewrites `smp_affinity` on its own schedule and undoes
manual pinning. Stop it: `systemctl stop irqbalance`.

## 2. RX steering: which queue, which CPU

| Mechanism | Where | Decides | Follows the consumer? | IPI? |
|---|---|---|---|---|
| RSS | NIC | hash(4-tuple) → indirection table → RX queue | no | no |
| RPS | kernel, after the IRQ | hash → backlog of another CPU | no | yes |
| RFS | kernel | CPU that last called `recvmsg` on the socket | yes | yes |
| aRFS | NIC filter set by the kernel (`ndo_rx_flow_steer`, needs `ntuple on`) | RX queue of the consumer's CPU | yes | no in steady state, yes while rules churn |
| ntuple | NIC filter you install | n-tuple match → named RX queue | yes, if you pick the queue | no |

- **RSS** is always on for a multiqueue NIC. It keeps a flow on one
  queue, but it does not know which thread reads the flow, so the queue
  is random with respect to your placement.
- **RPS/RFS** move the softirq with `net_rps_send_ipi()`
  (`smp_call_function_single_async`). These IPIs show as **Function
  call interrupts (CAL)** in `/proc/interrupts`.
- **Measured (2026-06-22):** on a read-heavy NVMe/TCP run, software RFS
  caused ~33k/s CAL IPIs and no throughput gain. The RFS knobs persist
  across runs, so stale settings keep making IPIs.
- **aRFS cannot steer the kernel NVMe/TCP host.** The host reads its
  sockets with `read_sock` from `io_work`, which never records RFS
  flows. So the initiator needs explicit ntuple rules too.
- **ntuple** is the deterministic, IPI-free choice. The listen port plus
  the host's ephemeral port identify one connection, so one rule per
  connection steers it to its thread's queue.

```sh
ethtool -x $DEV                          # RSS table + key
ethtool -X $DEV equal 8                  # spread over RX queues 0..7
echo 0  > /sys/class/net/$DEV/queues/rx-0/rps_cpus      # RPS off
echo ff > /sys/class/net/$DEV/queues/rx-0/rps_cpus      # RPS to CPUs 0-7
echo 32768 > /proc/sys/net/core/rps_sock_flow_entries   # RFS on ...
echo 2048 > /sys/class/net/$DEV/queues/rx-0/rps_flow_cnt  # ... per queue
echo 0 > /proc/sys/net/core/rps_sock_flow_entries       # RFS off ...
for q in /sys/class/net/$DEV/queues/rx-*/rps_flow_cnt; do echo 0 > $q; done
ethtool -K $DEV ntuple on
ethtool -N $DEV flow-type tcp4 dst-port 14420 src-port 37294 action 2
ethtool -n $DEV                          # list rules
ethtool -N $DEV delete 7                 # delete rule 7
```

Stale ntuple rules pin high RX queues and make `ethtool -L combined`
refuse to shrink the channel count. Delete them first.

## 3. TX steering: XPS

`xps_cpus` maps *sending CPU → TX queue*. A thread on CPU C sends on the
TX queue whose mask contains C. With that queue's IRQ also near C, the
whole TX path stays local. This matters most for a target serving reads
(send-heavy). `xps_rxqs` is a variant: TX follows the flow's RX queue.

The mask is hex, in 32-bit words, high word first: CPU 4 = `00000010`,
CPU 32 = `00000001,00000000`.

```sh
echo 00000010 > /sys/class/net/$DEV/queues/tx-2/xps_cpus   # CPU 4 -> tx-2
echo 0        > /sys/class/net/$DEV/queues/tx-2/xps_cpus   # off
```

## 4. Offloads and coalescing

| Feature | What it does | Default use |
|---|---|---|
| GRO | stack merges same-flow segments into one big skb in the NAPI poll; lossless | on |
| GSO | kernel splits a big TX buffer into MTU frames as late as possible | on (fallback) |
| TSO | NIC splits a big TCP TX buffer | on |
| LRO | NIC merges RX segments; can lose header fields and breaks forwarding | off |
| IRQ coalescing | NIC waits up to N µs or K frames before an IRQ | tune per workload |

```sh
ethtool -K $DEV gro on gso on tso on      # or off
ethtool -K $DEV lro off
ethtool -k $DEV                           # all feature states
echo 20000 > /sys/class/net/$DEV/gro_flush_timeout      # hold NAPI longer
echo 2     > /sys/class/net/$DEV/napi_defer_hard_irqs
ethtool -c $DEV                           # show coalescing
ethtool -C $DEV rx-usecs 50 rx-frames 32  # or: adaptive-rx on
```

## 5. Do not put the RX softirq and the consumer on one logical CPU

Putting the IRQ and the consumer thread on the same CPU cuts IPIs. That
is right when many flows share a core. For **one fast connection per
core** it is wrong: the RX softirq (GRO, TCP receive, copy into the
socket) and the consumer's recv/copy are both heavy. On one logical CPU
they run in series and the CPU caps the flow.

Run them on two logical CPUs. Best is the IRQ CPU's **HT sibling**: a
different logical CPU on the same physical core, so they share L1/L2
and the data stays warm.

Measured 2026-06-23 (commit `b74055b`): bnxt_en 10GbE, one connection,
64K, qd128, one ioutgt instance, only the io-thread moved:

| io-thread vs its RX IRQ | 64K randwrite | 64K randread |
|---|---|---|
| same logical CPU | 888 MiB/s | — |
| other physical core, same node | ~1040 MiB/s | — |
| **HT sibling** | **~1075 MiB/s** (1041–1092) | **~1107 MiB/s** |
| nvmet, same rig (no pinning) | ~825–1070 MiB/s | ~1116 MiB/s |

Reads are send-heavy on the target and do not care. Writes do. nvmet
shows the same spread because its `io_work` lands on its IRQ CPU by
chance. A far NUMA node measured as fast as a near one: CPU-level
separation is what matters.

## 6. What the repo's helpers do

All helpers are in `ioutgt-nvme/testing/common/nic.sh`. The `tune_*` helpers run
after `connect`, when the queues exist. All of them except
`tune_initiator_rdma` read placement from ioutgt's control socket
(`LIST_CONTROLLER`, the data behind `ioutgt list`), so they skip nvmet
and SPDK targets. `NIC_TUNE=0` turns all NIC changes off.

| Helper | Called from | Does |
|---|---|---|
| `nic_offloads` | `up` (TCP, SPDK) | `gro`/`gso`/`tso` on for both NICs |
| `nic_size_queues` | `up` (TCP, SPDK) | default: `NR_QUEUES` = the NIC's current channels (capped at nproc), NIC not retuned. `NR_QUEUES` set by the user: min(request, nproc, max Combined), clears ntuple rules and retunes Combined to match; a NIC without combined channels is capped at its current count and not retuned. Persisted either way |
| `tune_target_nic` | after `connect` (TCP, SPDK) | per IO queue: see diagram below |
| `tune_initiator_tcp` | after `connect` (TCP) | initiator ntuple rule per connection (`src-port $IOUTGT_PORT dst-port <ephemeral>`) to queue qid−1; IRQ → 2nd-lowest CPU of that blk-mq hctx; RPS/RFS off (`ec82c16`) |
| `tune_target_rdma` | after `connect` (RDMA) | IRQ of CQ vector = qid (`mlx5_comp<qid>@pci:<bdf>`) ← io-thread group; io-thread → HT sibling; no ntuple/XPS/RPS (RoCE skips netdev queues) |
| `tune_initiator_rdma` | after `connect` (RDMA) | initiator CQ vector i (qid i+1) IRQ → HT sibling of the lowest hctx CPU (`bef9102`) |
| `tune_status` | `status` | per queue: io-thread affinity vs IRQ effective CPU; verdict `OK`, `SAME-CPU`, or `NO-IRQ` |

`tune_target_nic`, per IO queue (NIC queue i = qid i+1 = io-thread i):

```text
 ioutgt LIST_CONTROLLER: qid, tid, group_cpus, peer ip:port
   │
   ├─1─► stop irqbalance; rx/tx IRQ smp_affinity_list := group_cpus
   ├─2─► read effective CPU C' ─► iothread_cpu(): HT sibling of C'
   │      (SMT off: another core in the group) ─► taskset the tid
   ├─3─► xps_cpus[tx-i] := io-thread CPU
   ├─4─► RPS/RFS off (rps_sock_flow_entries, rps_flow_cnt, rps_cpus = 0)
   └─5─► ntuple on; clear old rules;
         flow-type tcp4 src-port <host port> dst-port $IOUTGT_PORT
         action i
```

`tune_status` prints `separation: OK` when every io-thread runs on a
different CPU than its RX IRQ. `NO-IRQ` means no IRQ label matched, so
the check could not run. It is not a pass.

## 7. Observability

```sh
# per-queue IRQ counts + IPI rows (CAL = function call, RES = resched)
watch -n1 "grep -E 'CPU|$DEV|Function call|Rescheduling' /proc/interrupts"

# who sends IPIs (finds RPS/RFS, wakeups)
bpftrace -e 'tracepoint:ipi:ipi_send_cpu { @[ksym(args.callsite)] = count(); }
             interval:s:3 { exit(); }'

# which thread does socket IO on which port (ss shows only the pid)
bpftrace -e 'kprobe:tcp_sendmsg { $sk=(struct sock*)arg0;
    @[comm,tid] = ($sk->__sk_common.skc_dport >> 8) |
                  (($sk->__sk_common.skc_dport & 0xff) << 8); }
    interval:s:3 { print(@); clear(@); }'

mpstat -P ALL 1        # %soft per CPU
ethtool -S $DEV        # driver and per-queue counters
```

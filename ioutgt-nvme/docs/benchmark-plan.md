# Benchmark plan

How ioutgt is compared with kernel nvmet. The real-wire A/B part runs
today; its results are the [`README.md`](../README.md#performance)
performance tables. Internal A/B numbers live in
[`perf-notes.md`](perf-notes.md).

## What runs today

| Piece | As built |
|-------|----------|
| Driver | `ioutgt-nvme/testing/run_fio_perf.sh <target> <transport>`: up → start → connect → fio_perf → disconnect → stop → down |
| Targets | `ioutgt`, `nvmet`, `ioutgt_nvmet` (both, back to back), `spdk` |
| Transports | `tcp`, `rdma` (`ioutgt-nvme/testing/two_nic/realwire_{tcp,rdma,spdk}.sh`) |
| Wire | two cabled NIC ports, each in its own network namespace. TCP crosses the cable. RDMA does **not**: when both ports are on one HCA (as on the test box), the HCA loops RoCE internally (`*_bytes_phy` counters stay flat). A ping across the namespaces does not prove the RDMA path is on the wire. |
| Backends | same kind for both targets (`IOUTGT_BACKEND`, `NVMET_BACKEND`) (use the same drive model for both) |
| Workloads | `fio_perf` (`ioutgt-nvme/testing/common/fio.sh`): randread / randwrite × 4k / 64k, io_uring, direct; `FIO_JOBS`, `FIO_QD`, `FIO_SECS` |
| Metrics | IOPS, bandwidth, fio user/sys CPU; for ioutgt also the busiest queue thread's user/sys CPU |
| Controls | NIC IRQ / RX-queue placement after connect is **ioutgt-only**, except the RDMA initiator CQ IRQs, which are placed for nvmet too. For an equal A/B, run with `NIC_TUNE=0` or tune nvmet by hand. The target io-thread is pinned with `taskset` (`ioutgt-nvme/testing/common/nic.sh`). Keep fio off the io-thread's CPU. |
| Fairness | configure nvmet the same way: inline data size, queue count, MDTS, digests, IRQ placement, same drive model |

## Still open

| Gap | Plan |
|-----|------|
| Workloads | add 128k sequential read/write and a 70/30 randrw mix; QD ∈ {1, 32, 128}; numjobs ∈ {1, 4}; 3 repetitions with ramp |
| Latency | mean / p99 / p99.9 from fio clat |
| Cost | target CPU per IOP for both targets (nvmet via system CPU), RSS, syscalls/s, context switches |
| Profiling | perf record + flamegraph on both targets at 4k randread QD32 and 128k read QD32 |
| Run record | kernel version, mitigations, NIC offloads, CPU governor for every run |

## Optimization gate

A performance change is merged only if it improves at least one primary
metric with no p99 regression on the primary workloads. Compare runs
from the same session.

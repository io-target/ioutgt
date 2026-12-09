# ioutgt-nvme

A userspace NVMe target on the [`ioutgt`](../ioutgt/) storage-target
library: the sans-IO NVMe codec, the target model (subsystems,
namespaces, controller registry), NVMe command execution, and the
NVMe/TCP and NVMe/RDMA transports, shipped as one binary,
`ioutgt-nvme --transport tcp|rdma`. Protocol behavior mirrors the Linux
kernel target (nvmet); interop is validated against the kernel NVMe/TCP
and NVMe/RDMA host drivers.

## Building

```sh
cargo build --release -p ioutgt-nvme                         # ./target/release/ioutgt-nvme
cargo build --release -p ioutgt-nvme --no-default-features   # NVMe/TCP only
```

The `rdma` feature (default-on) builds the NVMe/RDMA transport and turns
on `ioutgt/rdma`; it needs the rdma-core headers (`libibverbs-dev`,
`librdmacm-dev`) and clang libs ≤ 19 (set `LIBCLANG_PATH` when the
system clang is newer; see
[rdma-mummy-sys#24](https://github.com/RDMA-Rust/rdma-mummy-sys/issues/24)).
`--no-default-features` needs neither. Linux ≥ 6.11, Rust ≥ 1.88.

## Running

```sh
# NVMe/TCP, one subsystem, one 1 GiB memory namespace
ioutgt-nvme --listen 0.0.0.0:4420 --io-threads 4 --backend memory --mem-size-mb 1024
# NVMe/RDMA on an RDMA-capable NIC's address
ioutgt-nvme --transport rdma --listen <rdma-ip>:4420 --backend /dev/nvme0n1
# the target model from a kernel-nvmet JSON save (nvmetcli)
ioutgt-nvme --config /etc/nvmet/config.json --io-threads 4
# runtime control
ioutgt-nvme list
ioutgt-nvme stat -i 1
```

Every flag, the config file, the control API and host connection:
[`docs/usage.md`](docs/usage.md).

## Performance

**NVMe/RDMA** (mlx5 100 GbE HCA, RoCEv2, looped inside the HCA)

| phase | ioutgt IOPS | ioutgt BW | nvmet IOPS | nvmet BW | ioutgt vs nvmet |
|-------|------------|-----------|------------|----------|-----------------|
| 4k randread | 254.2k | 993 MiB/s | 228.7k | 894 MiB/s | **+11.1%** |
| 4k randwrite | 259.6k | 1014 MiB/s | 261.0k | 1020 MiB/s | −0.5% |
| 64k randread | 128.7k | 8044 MiB/s | 63.3k | 3957 MiB/s | **+103.3%** |
| 64k randwrite | 127.1k | 7943 MiB/s | 61.4k | 3836 MiB/s | **+107.0%** |

**NVMe/TCP** (same NIC, over the cable)

| phase | ioutgt IOPS | ioutgt BW | nvmet IOPS | nvmet BW | ioutgt vs nvmet |
|-------|------------|-----------|------------|----------|-----------------|
| 4k randread | 239.5k | 936 MiB/s | 111.0k | 434 MiB/s | **+115.8%** |
| 4k randwrite | 249.3k | 974 MiB/s | 116.0k | 453 MiB/s | **+114.9%** |
| 64k randread | 52.9k | 3308 MiB/s | 28.1k | 1754 MiB/s | **+88.3%** |
| 64k randwrite | 34.8k | 2176 MiB/s | 17.0k | 1062 MiB/s | **+104.7%** |

For scale: the backing SSD does 122k IOPS (7.6 GiB/s) at 64k random
locally, and raw RDMA reaches 98 Gb/s (`ibperf`) — the single-job
64k RDMA numbers are one queue thread saturating the drive's 64k
ceiling through one QP.

Both tables come from the in-repo realwire drivers,
`testing/two_nic/realwire_tcp.sh` and `testing/two_nic/realwire_rdma.sh`:
target and initiator run on one host, each NIC port in its own network
namespace, with the kernel host driver on the initiator side and the
in-kernel nvmet target measured back to back on the same path. TCP
crosses the physical cable. RDMA does not on this box: both ports belong
to one HCA, which loops RoCE internally, so those numbers exercise the
HCA but are not bounded by the 100 GbE link. fio ran
as a single job at qd 128, 15 s/phase, on real NVMe SSD backends, pinned
with `taskset`; post-connect the harness pins the RX/CQ IRQ placement, so
ioutgt's single-job numbers are reproducible across reconnects instead
of an RSS/vector placement lottery. This tuning is not symmetric: for
nvmet only the RDMA initiator CQ IRQs are placed, and its TCP runs keep
default RSS. To reproduce:

```sh
export NIC_T=<port0> NIC_I=<port1>       # two cabled ports, NOT your mgmt NIC
export IOUTGT_BACKEND=/dev/nvmeXn1 NVMET_BACKEND=/dev/nvmeYn1
export NR_QUEUES=16 QUEUE_SIZE=128 FIO_JOBS=1 FIO_QD=128 FIO_SECS=15
W=ioutgt-nvme/testing/two_nic/realwire_tcp.sh   # or realwire_rdma.sh
$W up
$W start && $W connect
taskset -c <cpu> $W fio_perf
$W disconnect && $W stop
$W down
```

## Testing

```sh
cargo test -p ioutgt-nvme                # codec, fuzz, in-process integration suites
ioutgt-nvme/testing/run_interop.sh       # VM: discover/connect, fio --verify, fs stage
ioutgt-nvme/testing/run_interop.sh ioutgt_fio   # only the fio data-integrity stage
ioutgt-nvme/testing/run_vmtest.sh ioutgt-nvme/testing/vmtest/   # every guest test
ioutgt-nvme/testing/run_affinity.sh      # multi-NUMA guest: spread_cpus placement
ioutgt-nvme/testing/run_rdma_loopback.sh # rxe: verbs/CM + NVMe/RDMA loopback tests
ioutgt-nvme/testing/run_rdma_connect.sh  # rxe: kernel nvme-rdma host bring-up
ioutgt-nvme/testing/ioutgt_xfstests.sh   # xfstests -g quick over TCP and RDMA
```

The VM tests need only [virtme-ng](https://github.com/arighi/virtme-ng)
(`vng`) on `PATH`: the guest boots the running kernel and sees the
checkout over 9p. The harness binds port 14420, not 4420. Layout, knobs
and how to test a kernel under development:
[`testing/README.md`](testing/README.md). Real-wire A/B runs against
nvmet need two cabled NIC ports: `testing/run_fio_perf.sh` and
`testing/two_nic/` ([`docs/benchmark-plan.md`](docs/benchmark-plan.md)).

## Documentation

- [`docs/architecture.md`](docs/architecture.md) — as-built spec of the
  NVMe side (the engine underneath: [`ioutgt/docs/architecture.md`](../ioutgt/docs/architecture.md)).
- [`docs/usage.md`](docs/usage.md) — command line, config file, control
  API, host connection, test harnesses.
- [`docs/nvme-tcp.md`](docs/nvme-tcp.md) — the NVMe/TCP transport: PDU
  phase machine, gather/zero-copy send, copy budget, recv ring.
- [`docs/nvme-rdma.md`](docs/nvme-rdma.md) — the NVMe/RDMA transport:
  wire protocol, CM, queue pipeline, poll mode.
- [`docs/nvmet-comparison.md`](docs/nvmet-comparison.md),
  [`docs/nvmet-gap-analysis.md`](docs/nvmet-gap-analysis.md) — against
  the Linux kernel NVMe target.
- [`docs/perf-notes.md`](docs/perf-notes.md),
  [`docs/benchmark-plan.md`](docs/benchmark-plan.md),
  [`docs/nic-tuning.md`](docs/nic-tuning.md) — measurements, method,
  NIC placement.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE)
or [MIT license](LICENSE-MIT) at your option.

# ioutgt

A high-performance userspace storage target framework built on io_uring,
written in Rust. It speaks **NVMe/TCP** and **NVMe/RDMA** today; the
architecture is transport-independent and designed to grow NBD & iSCSI,
..., behind the same core.

## io_uring keeps going

I/O Batch Processing

Continuous performance optimization

New features are constantly emerging (multishot, net recv zero copy,
iopoll, io-uring slots in future, dmabuf read/write in future, ...)

## Rust

Memory safe modern programming language

Async/.await with Tokio & io_uring reactor

## userspace (compared with kernel nvme target)

Easy to develop and maintain

Crash in isolation

## Performance

Pass xfstests(./check -g quick) on nvme-tcp & nvme-rdma backed by
ioutgt target.

One process, one queue thread per NVMe queue, no locks in the data path,
single fio JOB with queue depth 128.

```text
   host (nvme-cli / fio)                    ioutgt target
   ┌───────────────┐    NVMe/TCP or      ┌──────────────────────────┐
   │ kernel nvme   │    NVMe/RDMA        │ queue thread (pinned)    │
   │ host driver   │ ◄════ wire ═══════► │  transport ⇄ slot engine │
   └───────────────┘                     │  ⇄ backend (io_uring)    │
                                         └────────────┬─────────────┘
                                                      ▼
                                              NVMe SSD (O_DIRECT)
```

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
`ioutgt-nvme/testing/two_nic/realwire_tcp.sh` and `ioutgt-nvme/testing/two_nic/realwire_rdma.sh`:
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
ioutgt-nvme/testing/two_nic/realwire_tcp.sh up       # or two_nic/realwire_rdma.sh
ioutgt-nvme/testing/two_nic/realwire_tcp.sh start && ioutgt-nvme/testing/two_nic/realwire_tcp.sh connect
taskset -c <cpu> ioutgt-nvme/testing/two_nic/realwire_tcp.sh fio_perf
ioutgt-nvme/testing/two_nic/realwire_tcp.sh disconnect && ioutgt-nvme/testing/two_nic/realwire_tcp.sh stop
ioutgt-nvme/testing/two_nic/realwire_tcp.sh down
```

## Roadmap

- Performance optimization.
- Analysis & Comparison with SPDK.
- Receive zero-copy for NVMe/TCP (io_uring `RECV_ZC`).
- In-band authentication.
- Metadata/PI formats.
- Cleanup and code simplification passes.
- More targets behind the same core: NBD, iSCSI.

## Workspace layout

Two packages:

| Package | Role |
|---------|------|
| `ioutgt` (`ioutgt/`) | the protocol-neutral library: queue engine, io_uring reactor, send/recv harness, queue lifetime, backends, control plane, queue-thread harness, RDMA verbs/CM layer (modules below) |
| `ioutgt-nvme` (`ioutgt-nvme/`) | the NVMe package: sans-io spec types + PDU codec, the target model (subsystems, namespaces, controller registry), NVMe command execution (dispatch, admin/IO handlers, fabrics), the NVMe/TCP (`tcp`) and NVMe/RDMA (`rdma`, default feature) transports, and the `ioutgt-nvme` binary (`--transport tcp\|rdma`) |

| `ioutgt` module | Role |
|-----------------|------|
| `engine` | protocol-neutral queue engine (slots, buffer pool, permits, `Backend`) |
| `uring` | per-thread io_uring reactor + op futures, Tokio park integration |
| `cpus` | locality-aware even CPU grouping for topology-aware pinning |
| `stream` | protocol-neutral stream send/recv harness (`StreamSender`/`StreamReader`) |
| `queue` | transport-shared queue lifetime: one task per command slot, drain-or-leak teardown |
| `backend` | null / memory / file backends (`file` also serves block devices) |
| `control` | UDS JSON control plane + backend selection (feature `control`, default) |
| `harness` | shared target harness: spawn, queue-thread pool, control server, `stat` client (feature `harness`, default) |
| `rdma` | protocol-neutral RDMA verbs / RDMA-CM layer: CM channel and listener (generic over the protocol's connect admission), reactor-driven CQ reaping, work-request helpers and stats (feature `rdma`, default; needs rdma-core) |

## Documentation

- [`docs/usage.md`](docs/usage.md) — command line, config file, control
  API, host connection, test harnesses.
- [`docs/architecture.md`](docs/architecture.md) — the transport-neutral
  architecture specification (thread model, reactor, command-slot
  lifecycle, transport contract).
- [`docs/nvme-tcp.md`](docs/nvme-tcp.md) — the NVMe/TCP transport: PDU
  phase machine, gather/zero-copy send, copy budget, recv ring.
- [`docs/nvme-rdma.md`](docs/nvme-rdma.md) — the NVMe/RDMA transport:
  wire protocol, CM, queue pipeline, poll mode.
- [`docs/nvmet-comparison.md`](docs/nvmet-comparison.md) — subsystem-by-
  subsystem comparison with the Linux kernel NVMe target.
- [`docs/perf-notes.md`](docs/perf-notes.md) — measured optimization log.
- [`docs/roadmap.md`](docs/roadmap.md) — what's next (NBD/iSCSI,
  remaining perf work, protocol backlog).
- [`docs/benchmark-plan.md`](docs/benchmark-plan.md) — how the nvmet
  comparison above is run, and what is still unmeasured.

## VM testing

The acceptance tests run the kernel NVMe host against ioutgt inside a
throwaway [virtme-ng](https://github.com/arighi/virtme-ng) guest. They
need only `vng` on `PATH` — no disk image, no kernel build: the guest
boots the kernel the host is running and sees the checkout over 9p.

```sh
ioutgt-nvme/testing/run_interop.sh                  # the M4-M8 interop matrix
ioutgt-nvme/testing/run_vmtest.sh ioutgt-nvme/testing/vmtest/   # every guest test, with a pass/fail summary
VMTEST_KERNEL=~/git/linux-next ioutgt-nvme/testing/run_interop.sh   # a kernel under development
```

The harness, its knobs, and how to reuse it in another project are
described in [`ioutgt-nvme/testing/README.md`](ioutgt-nvme/testing/README.md).

## Requirements

- Linux ≥ 6.11 (`DEFER_TASKRUN` + multishot era; developed on 7.1)
- Rust ≥ 1.88 stable
- for the `rdma` feature — on by default in both `ioutgt` (its
  `ioutgt::rdma` layer) and `ioutgt-nvme` (the NVMe/RDMA transport, which
  turns `ioutgt/rdma` on): the rdma-core headers (`libibverbs-dev`,
  `librdmacm-dev`) and clang libs ≤ 19. `rdma-mummy-sys` runs bindgen at
  build time, which fails against clang-libs-22 (see
  [rdma-mummy-sys#24](https://github.com/RDMA-Rust/rdma-mummy-sys/issues/24));
  point `LIBCLANG_PATH` at a clang-19 install when the system clang is
  newer. `--no-default-features` builds either package without them
  (`ioutgt-nvme` then serves NVMe/TCP only)

## Installing

ioutgt is not published to crates.io — build it from this repository:

```sh
# NVMe/TCP + NVMe/RDMA (the RDMA transport needs rdma-core headers; see
# Requirements; add --no-default-features for a TCP-only build)
cargo install --git https://github.com/io-target/ioutgt ioutgt-nvme
```

or from a checkout, which is what you want while developing:

```sh
cargo build --release -p ioutgt-nvme   # ./target/release/ioutgt-nvme
```

The workspace ships one binary, `ioutgt-nvme`, whose `--transport` flag
selects NVMe/TCP or NVMe/RDMA; the `ioutgt` library behind it is not yet
a public API and is marked `publish = false`. Its modules keep the
dependency rules in [`docs/architecture.md`](docs/architecture.md) —
`engine` must not reach for `uring` — which a test checks
(`ioutgt/tests/layering.rs`). The NVMe codec modules share a package
with the transports, so their sans-IO rule is checked the same way
(`ioutgt-nvme/tests/layering.rs`).

## Status

Early development. Milestones and progress are tracked in
`docs/architecture.md`; interoperability is validated continuously
against the Linux kernel NVMe/TCP and NVMe/RDMA host drivers (VM gates
over loopback/rxe, plus data-integrity and performance gates on real
100 GbE RDMA hardware).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <http://opensource.org/licenses/MIT>)

at your option.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.

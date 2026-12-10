# ioutgt

> **This repository is archived.** The project continues under the name
> `iotgt`, in two repositories:
>
> - [io-target/iotgt](https://github.com/io-target/iotgt): the
>   protocol-neutral library crate.
> - [io-target/iotgt-nvme](https://github.com/io-target/iotgt-nvme): the
>   NVMe/TCP and NVMe/RDMA target built on it.
>
> Both start from this repository's `ioutgt/` and `ioutgt-nvme/`
> directories at commit `7af70af`. The history up to that commit stays
> here.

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

Against the in-kernel nvmet on a 100 GbE mlx5 box (single fio job, qd
128, 4k and 64k random read/write): −0.5% to +107% over NVMe/RDMA
(about 2× at 64k), +88% to +116% over NVMe/TCP. The tables, the rig and
how to reproduce them are in
[`ioutgt-nvme/README.md`](ioutgt-nvme/README.md#performance).

## Roadmap

- Performance optimization.
- Analysis & Comparison with SPDK.
- Receive zero-copy for NVMe/TCP (io_uring `RECV_ZC`).
- In-band authentication.
- Metadata/PI formats.
- Cleanup and code simplification passes.
- More targets behind the same core: NBD, iSCSI.

## Workspace layout

Two packages, each with its own README, `docs/` and `CLAUDE.md`:

| Package | Role |
|---------|------|
| [`ioutgt`](ioutgt/) | the protocol-neutral library: queue engine, io_uring reactor, send/recv harness, queue lifetime, backends, control plane, queue-thread harness, RDMA verbs/CM layer ([README](ioutgt/README.md), [architecture](ioutgt/docs/architecture.md)) |
| [`ioutgt-nvme`](ioutgt-nvme/) | the NVMe target on it: sans-IO NVMe codec, target model, command execution, the NVMe/TCP and NVMe/RDMA transports, and the one `ioutgt-nvme` binary (`--transport tcp\|rdma`) ([README](ioutgt-nvme/README.md), [architecture](ioutgt-nvme/docs/architecture.md)) |

The library's modules keep the dependency rules in its
[architecture spec](ioutgt/docs/architecture.md) — `engine` must not
reach for `uring` — which a test checks (`ioutgt/tests/layering.rs`).
The NVMe codec modules share a package with the transports, so their
sans-IO rule is checked the same way (`ioutgt-nvme/tests/layering.rs`).

## Quick start

```sh
cargo build --release -p ioutgt-nvme   # ./target/release/ioutgt-nvme
# NVMe/TCP on 0.0.0.0:4420, one subsystem with a 1 GiB memory namespace
./target/release/ioutgt-nvme --backend memory --mem-size-mb 1024
# from a Linux host
sudo modprobe nvme-tcp
sudo nvme connect -t tcp -a <target-ip> -s 4420 -n nqn.2026-06.io.ioutgt:test
```

Flags, the config file, the control API and host connection:
[`ioutgt-nvme/docs/usage.md`](ioutgt-nvme/docs/usage.md).

The acceptance tests run the kernel NVMe host against ioutgt inside a
throwaway [virtme-ng](https://github.com/arighi/virtme-ng) guest; they
need only `vng` on `PATH`:

```sh
ioutgt-nvme/testing/run_interop.sh      # the M4-M8 interop matrix
```

The harness and its knobs: [`ioutgt-nvme/testing/README.md`](ioutgt-nvme/testing/README.md).

## Documentation

- [`ioutgt/docs/architecture.md`](ioutgt/docs/architecture.md) — the
  library spec: thread model, reactor, command-slot lifecycle,
  transport contract, backends, control plane.
- [`ioutgt-nvme/docs/architecture.md`](ioutgt-nvme/docs/architecture.md)
  — the NVMe target spec: NVMe model, how the two transports fill in
  the contract, milestones.
- [`ioutgt-nvme/docs/nvme-tcp.md`](ioutgt-nvme/docs/nvme-tcp.md),
  [`ioutgt-nvme/docs/nvme-rdma.md`](ioutgt-nvme/docs/nvme-rdma.md) —
  the two transports.
- [`ioutgt-nvme/docs/nvmet-comparison.md`](ioutgt-nvme/docs/nvmet-comparison.md)
  — subsystem-by-subsystem comparison with the Linux kernel NVMe target.
- [`ioutgt-nvme/docs/perf-notes.md`](ioutgt-nvme/docs/perf-notes.md) —
  measured optimization log.
- [`docs/roadmap.md`](docs/roadmap.md) — what's next (NBD/iSCSI,
  remaining perf work, protocol backlog).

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

Neither package is published to crates.io yet; `ioutgt` (the library)
is set up to be publishable (`cargo publish --dry-run -p ioutgt` passes
in CI). Build the target from this repository:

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
selects NVMe/TCP or NVMe/RDMA.

## Status

Early development. Milestones and progress are tracked in
[`ioutgt-nvme/docs/architecture.md`](ioutgt-nvme/docs/architecture.md);
interoperability is validated continuously against the Linux kernel
NVMe/TCP and NVMe/RDMA host drivers (VM gates over loopback/rxe, plus
data-integrity and performance gates on real 100 GbE RDMA hardware).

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

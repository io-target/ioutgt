# ioutgt

A protocol-neutral storage-target engine on io_uring, in Rust. It holds
what a storage frontend (a block protocol over TCP or RDMA) composes:

- **engine** — the queue engine: a fixed command-slot array with one
  persistent task per tag, a per-queue buffer pool, connection permits,
  the `Backend` trait. No IO, no dependencies.
- **uring** — a per-thread io_uring reactor (`SINGLE_ISSUER |
  DEFER_TASKRUN`) and op futures under a Tokio current-thread runtime;
  idle waits are one `submit_and_wait`. Cross-thread entry goes only
  through a mailbox.
- **stream** — the zero-copy-aware gather-send harness (`StreamSender`)
  and recv byte source (`StreamReader`) for stream transports.
- **queue** — the queue lifetime `Queue<C, W>`: install, one task per
  command slot, drain-or-leak teardown.
- **backend** — null, memory and file / block-device backends.
- **control** — a Unix-socket JSON control server; protocols register
  their own ops.
- **harness** — the queue-thread pool, connection routing, stats and
  CPU pinning, generic over a `Transport`.
- **rdma** — an RDMA verbs / RDMA-CM layer: CM listener, reactor-driven
  CQ reaping, work-request helpers and stats.

The steady-state IO path does no allocation, takes no locks and does no
atomic read-modify-write. The design is specified in
[`docs/architecture.md`](docs/architecture.md); the send and recv
harnesses are walked through in [`docs/stream-sender.md`](docs/stream-sender.md)
and [`docs/stream-reader.md`](docs/stream-reader.md).

## Features

| Feature | Default | Gives |
|---------|---------|-------|
| `control` | on | the control socket and backend selection |
| `harness` | on | the queue-thread pool (implies `control`) |
| `rdma` | on | the RDMA verbs/CM layer |
| `test-helpers` | off | internal counters and loopback scaffolding for integration tests; never in production |

`rdma` links the system rdma-core and runs bindgen at build time: it
needs the rdma-core headers (`libibverbs-dev`, `librdmacm-dev`) and clang
libs ≤ 19 (point `LIBCLANG_PATH` at a clang-19 install when the system
clang is newer; see
[rdma-mummy-sys#24](https://github.com/RDMA-Rust/rdma-mummy-sys/issues/24)).
Without RDMA, depend on it with default features off:

```toml
ioutgt = { version = "0.1", default-features = false, features = ["control", "harness"] }
```

## A minimal frontend

The test-only `blk` frontend,
[`tests/blk_common/mod.rs`](tests/blk_common/mod.rs), is the smallest
complete `Transport`: a TCP block protocol (read, write, flush) routed
`Route::Any`, a `Queue<BlkReq, BlkReply>` fed by a `StreamReader`,
commands executed through the `Backend` trait, and its own control op.
[`tests/blk_frontend.rs`](tests/blk_frontend.rs) runs it end to end.
`ioutgt-nvme` (NVMe/TCP and NVMe/RDMA) is the production frontend.

## Requirements

- Linux ≥ 6.11 (`DEFER_TASKRUN` and multishot); the provided-buffer recv
  ring needs incremental buffer rings (`IOU_PBUF_RING_INC`, ≥ 6.12)
- Rust ≥ 1.88

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE)
or [MIT license](LICENSE-MIT) at your option.

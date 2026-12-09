# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

ioutgt is a userspace storage target on io_uring, in Rust (edition 2024,
MSRV 1.88, Linux ≥ 6.11). The workspace is two packages, each with its
own `CLAUDE.md`, `README.md` and `docs/`:

- [`ioutgt/`](ioutgt/CLAUDE.md) — the protocol-neutral library: queue
  engine, io_uring reactor, stream harness, queue lifetime, backends,
  control plane, queue-thread harness, RDMA verbs/CM layer.
- [`ioutgt-nvme/`](ioutgt-nvme/CLAUDE.md) — the NVMe target on it:
  codec, target model, command execution, the NVMe/TCP and NVMe/RDMA
  transports, the one `ioutgt-nvme` binary, and the VM/perf test suites
  (`ioutgt-nvme/testing/`).

Each package's `docs/architecture.md` is the authoritative as-built spec
for its side; keep it updated when behavior changes. `docs/roadmap.md`
(here) lists what comes next, including the phase-2 repo split.

The project is still early-stage, with a public GitHub repo:
refactoring and public-API changes are fine when they improve the design
— no deprecation shims or backward-compatibility layers needed.

## Workspace commands

```sh
cargo build --release -p ioutgt-nvme   # the target binary (--transport tcp|rdma)
cargo test --workspace                 # unit + in-process integration suites
cargo clippy --workspace --all-targets
cargo fmt --all
ioutgt-nvme/testing/run_interop.sh     # VM interop, the primary acceptance test
```

Package-level commands (one test file, feature checks, the VM suites and
their knobs) are in each package's `CLAUDE.md`.

Lints are workspace-level (root `Cargo.toml`): `unsafe_op_in_unsafe_fn`
is deny; `missing_docs`, `undocumented_unsafe_blocks`, and
`clippy::cast_possible_truncation` are warn — new public items need doc
comments, new `unsafe` blocks need `// SAFETY:` comments. The release
profile (also root `Cargo.toml`) keeps `debug = true` for
perf/flamegraph work.

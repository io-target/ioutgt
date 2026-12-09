# CLAUDE.md — ioutgt (the library)

Guidance for Claude Code when working in `ioutgt/`. Workspace-wide notes
(lints, early-stage policy) are in the root `CLAUDE.md`.

## Project

`ioutgt` is the protocol-neutral storage-target library: one crate, nine
modules. `docs/architecture.md` is the authoritative as-built spec for
this side — thread model, reactor, command-slot lifecycle, transport
contract, module map. Keep it updated when behavior changes.
`ioutgt-nvme` (sibling package) is the frontend built on it; its spec
covers the NVMe side.

## Commands

Run from the workspace root.

```sh
cargo test -p ioutgt                          # unit + integration tests
cargo test -p ioutgt --test uring_echo        # one integration test file
cargo test -p ioutgt --test layering          # the module DAG
cargo test -p ioutgt --test blk_frontend      # the test-only blk frontend end to end
cargo check -p ioutgt --no-default-features   # also: --features control|harness|rdma|test-helpers, --all-features
cargo test -p ioutgt --no-default-features --features control,harness   # no rdma-core needed
cargo doc -p ioutgt --no-default-features --features control,harness --no-deps
cargo publish --dry-run -p ioutgt             # never without --dry-run
```

Every feature combination must build without warnings (an import only
one feature uses is gated with it); CI checks each one.

## Module map

`control`, `harness` and `rdma` are default-on features (`rdma` links the
system rdma-core and needs libclang ≤ 19 to build); `test-helpers`
exposes internal counters and the RDMA loopback scaffolding
(`ioutgt::rdma::verbs`) to tests only. `ioutgt-nvme` takes `ioutgt` with
default features off, so its TCP-only build needs no rdma-core.

| Module | Role | May import |
|---|---|---|
| `engine` | queue engine: slots, buffer pool, permits, `Backend`, `QueueCore<C>`, limits | nothing (no `crate::` sibling, no external crate) |
| `uring` | per-thread io_uring reactor + op futures, mailbox, Tokio park integration | no sibling module |
| `cpus` | locality-aware even CPU grouping (`spread_cpus`) | no sibling module |
| `stream` | `StreamSender` (gather/ZC send) and `StreamReader` (recv byte source) | `engine`, `uring` |
| `queue` | `Queue<C, W>`: install, one task per command slot, drain-or-leak teardown | `engine`, `uring` |
| `backend` | null / memory / file backends (`file` also serves block devices) | `engine`, `uring` |
| `rdma` | RDMA verbs / RDMA-CM layer: CM listener over a `CmAdmit` rule, CQ reaping, WR helpers, WR stats (feature `rdma`) | `engine`, `uring` |
| `control` | UDS JSON control server (`CtlOps`, `GET_STATS`) + backend selection (feature `control`) | `engine`, `backend`, `cpus` |
| `harness` | `spawn()`, `Transport` + `Route`, queue-thread pool, `ctl` client (feature `harness`) | `engine`, `uring`, `cpus`, `control` |

`tests/layering.rs` checks the table: a `crate::<sibling>` path it does
not allow fails, as does an external crate in `engine`. Module internals
are `pub(in crate::<module>)`; `pub(crate)` is only for an item one
module provides a sibling. The library names no protocol: the harness
reaches protocol state only through a `Transport`'s associated types
(`Config`, `Port`, `Event`), the control server only through `CtlOps`,
and the RDMA listener only through `CmAdmit`; `tests/blk_frontend.rs`
runs the whole stack with a non-NVMe protocol.

Threading (`harness`): a control thread on plain Tokio accepts, runs the
transport's handshake, and routes the connection to a pinned queue
thread by the returned `Route` (`Admin`, `Io(n)` → io thread `n % N`,
`Any` → round-robin). Each queue thread runs its own io_uring
(`SINGLE_ISSUER | DEFER_TASKRUN`) under a Tokio current-thread runtime
with no Tokio IO driver; the reactor hooks `on_thread_park` so idle waits
become one `submit_and_wait` syscall. Per connection, a transport's
`run_queue()` installs a `Queue`, which spawns one persistent task per
command slot ("task per tag"); the recv path, slot tasks and send path
meet only in the queue's slot engine and send list.

## Invariants — do not break

- **Zero steady-state allocation, zero locks, zero atomic RMW on the IO
  path.** All slots/buffers/tasks are preallocated at queue install.
- **Cross-thread communication into a queue thread goes only through its
  mailbox** (`ioutgt::uring`). Queue-thread handles are deliberately not
  `Send`; the type system enforces this rule.
- **Reactor cancellation safety**: the slab entry, not the op future,
  owns kernel-visible resources. A future dropped mid-flight orphans its
  entry; the entry is freed only on the terminal CQE. Anything touching
  `ioutgt::uring` op lifecycles must preserve this (stress-tested by
  `tests/uring_drop_stress.rs`). The reactor internals
  (`Reactor::current`, `submit_op`, the slab, `Op`/`MultiOp`/`OpEntry`)
  are `pub(in crate::uring)`: no sibling module may reach them.
- **The module DAG above holds** (`tests/layering.rs`). `engine` stays
  dependency-free and in particular must not import `uring`; the pieces
  that need both live in their own modules (`stream`, `queue`).

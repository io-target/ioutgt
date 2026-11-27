# Crate coupling & complexity review

A snapshot of inter-crate dependencies, edge coupling, and per-crate
complexity. Numbers reflect commit `e12c64b` (2026-08-30; line counts from the working tree at that commit). Re-run the
appendix commands before trusting them on a newer tree.

## 1. Dependency graph

From each `crates/*/Cargo.toml`:

```text
leaves     ioutgt-core (0 deps)   ioutgt-uring (0)   ioutgt-cpus (0)
mid        ioutgt-nvme    → core, cpus
           ioutgt-backend → core, uring
           ioutgt-stream  → core, uring
           ioutgt-control → core, backend, cpus
infra      ioutgt-harness → core, backend, control, cpus, uring
frontends  ioutgt-nvme-tcp  → core, nvme, uring, stream, backend,
                              control, harness
           ioutgt-nvme-rdma → core, nvme, uring, backend, control,
                              harness
```

Strict DAG, no cycles, three zero-dependency leaves. `ioutgt-harness`
and `ioutgt-control` reach no NVMe code: the model they use (subsystem
tables, controller registry, engine limits) lives in `ioutgt-core`.

## 2. Edge coupling

Refs = total `ioutgt_X::` paths on an edge; roots = distinct first path
segments (≈ modules or item families). Few roots = a narrow interface.

| Edge | Refs / roots | Verdict |
|------|--------------|---------|
| tcp → core | 25 / 9 | widest; tcp is the composing frontend, by design |
| nvme → core | 19 / 6 | the model seam |
| rdma → uring | 16 / 6 | verbs/CQ plumbing on the reactor |
| tcp → nvme | 15 / 6 | dispatch + codec |
| rdma → core | 15 / 7 | slot engine + model |
| rdma → nvme | 11 / 6 | capsule dispatch |
| harness → core | 10 / 5 | model + permits |
| all others | ≤ 9 / ≤ 7 | narrow |

Thin edges worth noting: `harness → control` (7 / 3), `control →
backend` (1 / 1, `AnyBackend` for the factory), `nvme → cpus` (1 / 1,
thread identity at Connect). No edge uses more than 9 roots, so no
crate reaches deep into another. **No suspicious coupling.**

## 3. Internal complexity (most → least)

`src` only. unsafe = lines containing `unsafe`; state = `Cell` /
`RefCell` / `Rc` / `Arc` / `Atomic` sites; branches = `if` / `match` /
`while` / `for`; tests = LOC under the crate's `tests/`.

| # | Crate | LOC | unsafe | branches | state | tests | Why here |
|---|-------|-----|--------|----------|-------|-------|----------|
| 1 | `ioutgt-nvme-rdma` | 4570 | **66** | 269 | 68 | 0 | largest by every measure; `target.rs` 1584; verbs FFI + QP/CQ lifecycle + capsule state machine |
| 2 | `ioutgt-uring` | 3364 | 47 | 183 | 55 | 1430 | most dangerous: unsafe tied to kernel-visible op lifetimes; biggest API (79 `pub fn`) |
| 3 | `ioutgt-core` | 2556 | 15 | 114 | **78** | 0 | highest state density (slot/pool/permit state machines); files stay ≤ 683 |
| 4 | `ioutgt-nvme` | 2852 | **0** | 135 | 55 | 391 | broad, not deep: protocol breadth, low branch density, no unsafe |
| 5 | `ioutgt-nvme-tcp` | 2245 | 16 | 128 | 38 | 3817 | `recv.rs` (764) is a dense PDU/R2T/digest state machine |
| 6 | `ioutgt-harness` | 1901 | 2 | 118 | 37 | 0 | orchestration: `lib.rs` 1094 (pool/thread/teardown lifecycle) |
| 7 | `ioutgt-stream` | 1248 | 15 | 93 | 5 | 226 | ZC send lifecycle; compact |
| 8 | `ioutgt-backend` | 1029 | 12 | 76 | 6 | 228 | O_DIRECT / statx / ioctl unsafe |
| 9 | `ioutgt-control` | 962 | 0 | 41 | 4 | 0 | serde + tokio request handling |
| 10 | `ioutgt-cpus` | 922 | 6 | 73 | 0 | 0 | highest branch density (7.9 / 100 LOC), but pure, no async or state |

Largest files: `rdma/target.rs` 1584, `harness/lib.rs` 1094,
`rdma/cm.rs` 938, `uring/ops.rs` 838, `harness/client.rs` 807,
`uring/reactor.rs` 793, `tcp/recv.rs` 764, `core/pool.rs` 683,
`nvme/pdu.rs` 682, `stream/lib.rs` 682.

## 4. Watch items

- **`rdma/target.rs` (1584) and `harness/lib.rs` (1094)** are the only
  files over 1000 LOC; split them next if they grow.
- **`ioutgt-uring` holds the highest-stakes unsafe.** Its
  `drop_stress.rs` gate makes that acceptable; keep it mandatory for any
  op-lifecycle change.
- **Test asymmetry**: tcp has 3817 test LOC under `tests/`; rdma has
  none there (13 in-source `#[test]`s; real coverage is the VM interop
  gates). The most complex crate has the least in-tree testing.
- `harness/client.rs` (807) is the shared `ctl`/`list`/`stat` CLI
  client of both binaries, not test code.

## Bottom line

The dependency structure is clean: a strict DAG with narrow edges.
Complexity sits where the problem is hard (RDMA verbs, io_uring op
lifecycle), not in infrastructure. Track rdma's size versus its in-tree
tests.

## Appendix: how the numbers were produced

```sh
# dep edges
for c in crates/*/; do grep -oE '^ioutgt-[a-z-]+' $c/Cargo.toml; done

# edge coupling for crate $c using dep $dep (dashes → underscores)
grep -rho "ioutgt_${dep}::[A-Za-z_:]*" $c/src | wc -l            # refs
grep -rho "ioutgt_${dep}::[A-Za-z_]*"  $c/src | sort -u | wc -l  # roots

# per-crate metrics
find $c/src -name '*.rs' | xargs cat | wc -l                       # LOC
grep -rh "unsafe" $c/src --include='*.rs' | wc -l                  # unsafe
grep -rhoE "RefCell|Cell<|Rc<|Arc<|Atomic" $c/src | wc -l          # state
grep -rhoE "\bif \b|\bmatch \b|\bwhile \b|\bfor \b" $c/src | wc -l # branches
grep -rhE "pub (async )?fn" $c/src | wc -l                         # pub fns
find $c/tests -name '*.rs' | xargs cat | wc -l                     # tests
```

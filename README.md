# lockfreequeue

Rust library implementing a **Michael–Scott lock-free FIFO queue** (multi-producer, multi-consumer) using `AtomicPtr`, explicit memory orderings (`Acquire` / `Release` / `AcqRel` / `SeqCst`), and **crossbeam-epoch** for safe node reclamation (ABA-safe retirement).

This crate is a **library**, not a standalone executable. You run **tests** and **benchmarks** with Cargo, or add it as a dependency from another crate.

## Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) (stable), including `cargo`, `rustc`, `rustfmt`, and `clippy` (optional but recommended).

Install formatting and lint tools:

```bash
rustup component add rustfmt clippy
```

## Clone and enter the repository

```bash
git clone <your-repo-url>
cd lockfreequeue
```

## Build

```bash
cargo build
```

Release build:

```bash
cargo build --release
```

## Run tests

```bash
cargo test
```

Verbose output:

```bash
cargo test -- --nocapture
```

## Run benchmarks

Benchmarks use [Criterion](https://github.com/bheisler/criterion.rs). The first run compiles an optimized binary; subsequent runs print timing results.

```bash
cargo bench
```

Only build the benchmark binary without a long measurement run:

```bash
cargo bench --no-run
```

Faster local iteration (smaller sample; optional):

```bash
cargo bench --bench queue_bench -- --sample-size 10
```

## Lint and format

```bash
cargo fmt
```

Check formatting without writing files (as in CI):

```bash
cargo fmt --all -- --check
```

```bash
cargo clippy --all-targets --all-features
```

Treat warnings as errors (stricter):

```bash
cargo clippy --all-targets --all-features -- -D warnings
```

## Use as a dependency

In your crate’s `Cargo.toml`:

```toml
[dependencies]
lockfreequeue = { path = "../lockfreequeue" }
```

Example:

```rust
use lockfreequeue::LockFreeQueue;
use std::sync::Arc;
use std::thread;

fn main() {
    let q = Arc::new(LockFreeQueue::new());
    let q2 = Arc::clone(&q);
    thread::spawn(move || {
        q2.push(42);
    })
    .join()
    .unwrap();
    assert_eq!(q.pop(), Some(42));
}
```

Run that binary from the **consumer** project:

```bash
cargo run
```

## CI parity (one-liner checklist)

From the repo root, the same checks as GitHub Actions:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo build --verbose
cargo test --verbose
cargo bench --no-run
```

## License

Add a `LICENSE` file in the repository root if you publish this crate.

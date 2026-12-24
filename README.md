# jrtc-rs

A native Rust library for the ordinary Janus API. This initial workspace contains a contract inventory and data checks. It exposes no client operations, opens no sockets and starts no background tasks.

## Build and verify

Use rustup and PowerShell 7.2 or newer for the data checks. From the repository root, run the same checks as [CI](.github/workflows/ci.yml).

```powershell
rustup toolchain install 1.99.1 --profile minimal --component rustfmt,clippy --no-self-update
cargo build --locked --workspace
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --workspace --no-default-features
cargo test --locked --workspace --doc --all-features
$env:RUSTDOCFLAGS = '-D warnings'
cargo doc --locked --workspace --all-features --no-deps
cargo tree --locked --workspace --all-features --edges all
pwsh -NoProfile -File docs/baseline/check-baseline.ps1
```

For the separate online source verification, run `pwsh -NoProfile -File docs/baseline/verify-sources.ps1`. It reads pinned public archives in memory. The offline checks require only the checked-in data and installed tools.

## Scope

- [Source records, interpretation and gaps](docs/baseline/README.md)
- [Operations and fixture hashes](docs/baseline/operations.csv)
- [Transport and cancellation design](docs/baseline/transport.md)
- [Future measurement procedure](docs/baseline/performance.md)

The single package builds as `jrtc_rs`. Edition 2024 and resolver 3 use the pinned Rust 1.99.1 compiler as the initial MSRV, the only version tested here. Both feature selections have the same empty feature set. There are no runtime, development or build dependencies. Publication is disabled.

Use the [MIT licence](LICENSE) for the original work. Review new dependencies for necessity, licence, unsafe code, transitive features and runtime costs. Lock reviewed releases, pin Git dependencies and CI actions by exact commit, and review lockfile updates. Keep Python, FFI bindings, named plugins, administration, brokers and application logic outside the library.

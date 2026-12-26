# jrtc-rs

A native Rust library for the ordinary Janus API. It encodes requests and decodes replies and notifications. It opens no sockets and starts no background tasks.

## Message contracts

Build a `protocol::Request` with a transaction and a scoped `Operation`. Pass the current `auth::Credentials` to `Request::encode` at dispatch. Use `with_defaults` on a per-request override to fill missing fields. `Request::decode` checks a credential-free WebSocket request against the same rules. The library rejects extra outbound fields outside the opaque plugin body.

- WebSocket frames carry numeric session and handle IDs. REST routes carry those IDs in the path. REST info is a bodyless GET. Both info and ping omit credentials on either transport.
- A REST `Poll` carries query credentials separately. Supply them only to a percent-encoding query builder. Treat the URL, wire bytes, original fields, plugin data, server text and negotiation material as sensitive. Wrapper diagnostics redact these values. Exposing fields or bytes transfers that responsibility to the caller.
- Outbound identifiers, object keys and string values must be free of embedded NUL characters, including in nested plugin data. The literal characters `\u0000` are allowed when the backslash is escaped in JSON.
- `Response::decode` accepts one message. `PollReply::decode` also accepts an ordered array. Match `Reply` for typed fields. Unknown tags remain distinct from success. Re-encoding preserves JSON values and field presence, including extension numbers beyond the range of `u64` or the precision of `f64`. Object key order, whitespace and numeric spelling may change. Core IDs are positive `u64` integers. Decimal browser strings are exercised only by the [fixture test](tests/golden.rs).
- A frame or aggregate body is limited to 1 MiB and 64 nested containers. Polls accept 1–16 events. An ordered trickle batch contains 1–256 candidates. Send completion separately. The caller must enforce the wire cap while receiving bytes, before invoking the decoder.
- `transport::TransportError` separates provably unsent requests from unknown mutation outcomes. An ambiguous outcome requires reconciliation. The codec performs no retries, correlation or lifecycle management.

The [frozen traces](docs/baseline/fixtures/v1) cover the [operation inventory](docs/baseline/operations.csv). The server-info projection permits an absent `ipv6` flag in these traces. Offer and answer are supported on send. Inbound descriptions also recognize provisional answer and rollback. Media descriptions and candidate lines are opaque.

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

For the separate online source verification, run `pwsh -NoProfile -File docs/baseline/verify-sources.ps1`. It reads pinned public archives in memory. Run `cargo fetch --locked` before an offline build on a new machine.

## Scope

- [Source records, interpretation and gaps](docs/baseline/README.md)
- [Operations and fixture hashes](docs/baseline/operations.csv)
- [Transport and cancellation design](docs/baseline/transport.md)
- [Future measurement procedure](docs/baseline/performance.md)

The single package builds as `jrtc_rs`. Edition 2024 and resolver 3 use the pinned Rust 1.99.1 compiler as the initial MSRV, the only version tested here. Both feature selections have the same empty feature set. Serde provides typed decoding and serialization. Serde JSON uses `arbitrary_precision` to preserve opaque numbers. The boundary check pins the reviewed lockfile digest and checks dependency licences. Publication is disabled.

Use the [MIT licence](LICENSE) for the original work. Review new dependencies for necessity, licence, unsafe code, transitive features and runtime costs. Lock reviewed releases, pin Git dependencies and CI actions by exact commit, and review lockfile updates. Keep Python, FFI bindings, named plugins, administration, brokers and application logic outside the library.

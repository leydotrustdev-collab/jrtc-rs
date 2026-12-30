# jrtc-rs

A native Rust library for the ordinary Janus API. It encodes requests, decodes replies and notifications, and supports supervised WebSocket and REST transports. Networking starts only when explicitly requested.

## Message contracts

Build a `protocol::Request` with a transaction and a scoped `Operation`. Pass the current `auth::Credentials` to `Request::encode` at dispatch. Use `with_defaults` on a per-request override to fill missing fields. `Request::decode` checks a credential-free WebSocket request against the same rules. The library rejects extra outbound fields outside the opaque plugin body.

- WebSocket frames carry numeric session and handle IDs. REST routes carry those IDs in the path. REST info is a bodyless GET. Both info and ping omit credentials on either transport.
- A REST `Poll` carries query credentials separately. Supply them only to a percent-encoding query builder. Treat the URL, wire bytes, original fields, plugin data, server text and negotiation material as sensitive. Wrapper diagnostics redact these values. Exposing fields or bytes transfers that responsibility to the caller.
- Outbound identifiers, object keys and string values must be free of embedded NUL characters, including in nested plugin data. The literal characters `\u0000` are allowed when the backslash is escaped in JSON.
- `Response::decode` accepts one message. `PollReply::decode` also accepts an ordered array. Match `Reply` for typed fields. Unknown tags remain distinct from success. Re-encoding preserves JSON values and field presence, including extension numbers beyond the range of `u64` or the precision of `f64`. Object key order, whitespace and numeric spelling may change. Core IDs are positive `u64` integers. Decimal browser strings are exercised only by the [fixture test](tests/golden.rs).
- A frame or aggregate body is limited to 1 MiB and 64 nested containers. Polls accept 1–16 events. An ordered trickle batch contains 1–256 candidates. Send completion separately. The caller must enforce the wire cap while receiving bytes, before invoking the decoder.
- `transport::TransportError` separates provably unsent requests from unknown mutation outcomes. An ambiguous outcome requires reconciliation. The codec performs no retries, correlation or lifecycle management.

The [frozen traces](docs/baseline/fixtures/v1) cover the [operation inventory](docs/baseline/operations.csv). The server-info projection permits an absent `ipv6` flag in these traces. Offer and answer are supported on send. Inbound descriptions also recognize provisional answer and rollback. Media descriptions and candidate lines are opaque.

## WebSocket lifecycle

Use `transport::ws::Config::new` with a trusted `wss://` endpoint. The client verifies the certificate chain and host using WebPKI roots. `with_root` replaces these roots with a private DER trust anchor. Cleartext `ws://` requires a literal loopback address. The client rejects URL credentials, queries, fragments, redirects, extensions and any subprotocol selection other than a single `janus-protocol`.

1. Call `Connection::start` on a Tokio runtime with I/O and time enabled. One supervisor owns the reader and writer. `wait_open` returns the successful connection generation. Watch `state` or `changed` for loss. Intermediate states can coalesce.
2. Pass that generation, an encoded WebSocket request and an absolute `tokio::time::Instant` to `writer().try_send`. Admission never waits for capacity. `Receipt::wait` confirms a local flush only. A deadline is checked at admission and again before I/O. Use your own timeout to stop waiting on an earlier blocked write. Dropping a receipt cannot guarantee cancellation.
3. Drain `recv` promptly. Each frame carries validated, sensitive JSON and its original generation. Discard stale frames before routing, including those buffered before a reconnect. Malformed, binary or over-limit data and ingress overload terminate the connection. Inspect `state` for the reason and `monitor().snapshot()` for queue and worker counts.
4. Await `shutdown` to close admission, interrupt I/O or backoff, discard queued input and join the supervisor. This closes the underlying stream without waiting for a peer close handshake. Dropping the owner aborts the task. Neither path establishes remote cleanup.

Defaults cap input at 256 messages and 8 MiB of wire payload, and writes at 128 messages and 4 MiB including the current write. A single message, including fragments, is limited to 1 MiB. Separate limits apply to the HTTP upgrade (16 KiB) and control queue (eight commands). Counters exclude codec, TLS, kernel and caller-owned buffers.

The default open deadline is 10 s across DNS, TCP, TLS and upgrade. Each write has at most 15 s. WebSocket pings start after 20 s with 20 s to receive the matching pong. These control frames are independent of Janus ping messages. Reconnects are disabled by default. A positive `reconnects` allows that many retries across the connection lifetime on loss or timeout with full jitter, starting at a 250 ms ceiling that doubles up to 5 s. A fresh generation never replays a request. The transport performs no transaction matching or session recovery.

## Correlated WebSocket requests

Use `transaction::Client::start(config, transaction::Limits::default())` for
request matching. It owns one WebSocket supervisor. Use the raw
`transport::ws::Connection` separately when you need every wire frame.

1. Await `client.wait_open()` for a generation and clone `client.sender()` for
   concurrent callers. Call `sender.submit(generation, operation, &credentials,
   completion, deadline)` with an absolute Tokio deadline. Submission assigns
   a fresh transaction, registers it and attempts nonblocking write admission.
   The deadline includes encoding and is capped at 15 seconds.
2. Await the returned `Pending::wait()` or call `cancel()`. Dropping either the
   pending handle or its wait future removes the waiter. A deadline still
   expires when the handle is never polled. The writer checks the ticket again
   immediately before sending.
3. Drain `client.recv()` for notifications. Correlation runs first, including
   when a matched event also goes to this queue. Late events may appear here.
   Check generation and resource ownership before acting. Queue overflow stops
   the generation with `ws::Error::Overloaded` and requires resynchronization.
4. Keep a sender through `client.shutdown()` to inspect `sender.unresolved()`.
   Reconcile uncertain mutations externally before releasing each record with
   `sender.reconciled(&transaction)`. This confirmation neither queries the
   server nor sends another request.

Use `Completion::Automatic` for ordinary operations other than messages.
Keepalive and trickle finish with `Outcome::Acknowledged`. For a message,
select `Admission` to wait only for ACK, `Synchronous(package)` to wait for
plugin data in a success, or `Event { plugin, field }` to require a matching
event. The optional field matches an exact top-level string in plugin data.
Choose this rule only if it identifies the terminal event. An intermediate ACK
never extends the deadline. An event can arrive first. The caller interprets
the opaque result, including any plugin error. A matching Janus error returns
`transaction::Error::Janus`.

The default ceiling is 256 pending and unresolved entries combined and 8 MiB
of pending encoded requests and match rules. Transport budgets are separate.
Each generation is bound to this client and endpoint. A random client prefix
and a checked sequence prevent transaction reuse across reconnects. The client
does no automatic replay. A revoked queued ticket is unsent. After the writer
claims it, cancellation, timeout or connection loss can leave an unknown
outcome even if a flush has yet to finish. An unresolved mutation blocks
overlapping mutations in the same session or handle scope across reconnects.
Owner records contain identifiers and operation kinds only. They live in
memory. Preserve outstanding repair obligations before replacing the client.

## HTTP transport and long polling

**Qualification is local only.** The [HTTP fixtures](tests/http) exercise the
client against isolated peers. Live HTTP checks are required at JR-10.
No feature selection establishes live Janus interoperability or parity.

1. Build `transport::http::Config::new` with the ordinary endpoint, including
   its base path. Use verified HTTPS. Cleartext requires a literal loopback
   address. The client refuses redirects and URL credentials. Each exchange
   uses a fresh HTTP/1.1 connection without proxy discovery or automatic retry.
2. Start `transport::http::Client::start(config)` inside Tokio. Use one client
   per endpoint and security principal. Call `set_credentials` before admission
   and to rotate credentials for future commands and GET renewals. Combined
   credentials are limited to 1,024 UTF-8 bytes. Protect proxy and access logs.
   Authenticated polls put percent-encoded credentials in the query.
3. Call `submit(operation, completion, deadline)` and await the returned
   `transaction::Pending`. Use the same completion rules as for WebSockets.
   The client starts one poll per successful create or explicitly enabled
   claim. Never run another poller for that session. Only active sessions can
   receive scoped requests. Destroy, session expiry and matched missing-session
   errors retire the ID. Reuse requires a fresh client after shutdown.
4. Drain `recv()` for notifications in delivery order. A correlated event can
   complete a request before the POST returns. Its late ACK cannot replace that
   result. A poll gap or queue overflow stops the generation, including sibling
   sessions. Check `stopped()` and reconcile externally before replacement.
5. Await `shutdown()` to join all I/O. Inspect `unresolved()` and confirm
   authoritative reconciliation with `reconciled()`. A dropped waiter after
   write handoff cannot prove the remote operation was cancelled.

One supervisor owns up to eight concurrent commands and 32 session IDs over
its lifetime, including retired IDs. Commands have a 15-second absolute ceiling
independent of the 35-second maximum per poll. Each GET requests up to 16
events. Bodies are capped at 1 MiB while streaming. Pending requests and
repairs share 256 slots. Pending data and queued notifications each have an
8 MiB wire budget, with at most 256 notifications. Socket buffers, parsed
objects and caller-owned results need additional memory. The low-level HTTP
client leaves session keepalive scheduling to its caller.

## Managed Janus session

Use `session::Session::websocket` or `session::Session::http` on a Tokio runtime.
Each owner starts one dedicated transport with fixed credentials (1,024 bytes
combined). Leave WebSocket reconnects at zero. The session consumes lifecycle
notifications and supports scoped handle subscriptions. Claim, automatic
recovery and media negotiation remain outside the managed session.

1. Keep an `observer()` and share the owner with `Arc`. Concurrent `create().await`
   calls share one allocation and a 10 s default deadline. Save the whole binding,
   including the process-local generation. Check `observer.is_current(binding)`
   before using it. A session ID can be reused.
2. Set `session::Config::session_timeout` within the node's verified timeout.
   The default is 60 s. Both transports send a Janus keepalive after about 25 s
   with up to 10% jitter. `keepalive().await` requests an earlier heartbeat.
   Only a matching ACK refreshes the local deadline, measured from dispatch.
   A missed ACK (5 s by default), expiry or transport loss revokes the binding.
   HTTP retains one long poll. WebSocket control pings never refresh the session.
3. Await `close()` explicitly. Its first caller fences the binding immediately.
   Concurrent callers share the same cleanup budget (at most 5 s), at most one
   destroy and the local worker join. Cancelling a waiter leaves the worker
   responsible for the result. Owner drop alone requests local shutdown.
4. Inspect `observer.finished().await`. A lost response can leave a create,
   plugin command or destroy in `repair`. Preserve that record and the binding for authoritative
   reconciliation. Evidence lives in memory. A replacement requires a new owner.
   Never replay uncertain cleanup against a reused numeric ID.

The [session tests](tests/session) use isolated peers. Live qualification is pending.

## Generic plugin handles

Run `cargo run --locked --example echotest` for a [standalone example](examples/echotest.rs)
using the public API and an ephemeral loopback fixture. All package-specific
interpretation runs in the caller's adapter.

1. After create, call `session.plugin(package)`. Each session supports 16 distinct
   package slots. Repeated lookups share the same single-use allocation. Keep the
   owner alive and use a fresh session after detach or loss. Numeric IDs alone
   cannot identify a handle across sessions.
2. Call `subscribe()` before `attach(opaque_id, deadline)` for immediate events
   from the assigned ID. Only one subscription can be taken per slot. It retains
   one encoded frame up to 1 MiB by default. See [event routing](#event-routing)
   for queue budgets and loss handling. Retire the session on a critical gap or
   conflicting ID. Delivery begins
   when the attach success identifies the sender. A matching early detach
   invalidates the allocation.
3. Use `message` for a raw JSON object or `send::<P>` with a `plugin::Plugin`
   adapter. Select synchronous data or a matching event, optionally with an
   exact string field. An intermediate ACK cannot satisfy either. Use `admit`
   for receipt alone. Plugin rejection, numeric Janus errors and transport
   failures are distinct. Keep envelopes and application results private.
4. Await each `trickle` ACK in order, including separate completion.
   `hangup` ends media. `detach` releases a handle. Then explicitly close the session.

Plugin mutations share one nonwaiting slot per session. Concurrent operations
return `Busy` and a repeat attach after success returns `Duplicate`.
Use an absolute Tokio deadline within the session liveness window. The transport
caps requests at 15 seconds. Leave HTTP command capacity for heartbeats.
Cancellation before handoff revokes the ticket. If attach completion won,
look up the same package to recover its ID. If the outcome is unknown, further
plugin mutations are fenced. Close locally and preserve the observer's repair
for external reconciliation. Never replay the mutation or infer detach from drop.

## Event routing

For a managed handle on either transport, call
`handle.subscribe_with(jrtc_rs::events::Limits { items: 16, bytes: 262144 })`
before attaching. Both limits are inclusive. An invalid budget returns
`plugin::Error::Invalid` without consuming the subscription. Each of the 16
single-use slots can hold up to 64 events and 1 MiB of encoded payload.
This bounds the session's handle queues to 1,024 entries and 16 MiB of
payload. Metadata, transport buffers, transient decoding and events already
handed to the application are separate. Bound your own downstream queues.

- `recv().await` yields the decoded response. `recv_event().await` reads the
  same FIFO and returns a shareable envelope with the binding, sender,
  sequence, loss policy and encoded length. `response()` decodes on demand.
  Clones share the encoded payload. Keep the contents private. A cancelled
  wait consumes nothing. Dropping the subscriber ends delivery and releases
  queued data. A second subscription is rejected.
- The reader checks generation, session, handle and applicable package.
  A matching transaction is resolved before queue admission. Managed handle
  notifications bypass the redundant session FIFO. Session expiry still
  goes to the supervisor. No subscriber callback runs on the receive path.
- Only a plain, uncorrelated `slowlink` sample is diagnostic. Its fields are
  `janus`, `session_id`, `sender`, `uplink`, `lost`, optional `mid` and optional
  string `media`. On exhaustion, the incoming sample is dropped and counted.
  The sequence includes these gaps. Extensions, correlated messages,
  negotiation, plugin data and lifecycle changes are critical.
- Losing a critical notification to either limit or failed re-encoding
  clears the backlog, wakes a pending receive and permanently returns
  `Lagged` for this allocation. Other handles and heartbeats can progress.
  Preserve any transaction outcome, close the session and reconcile
  before using a fresh owner. No replay or automatic recovery occurs.
  An admitted remote detach retires the handle immediately. Its FIFO prefix
  and final detach can drain in order while the session remains current.
  Local release, unknown outcome or session loss revokes unread data.
- `subscription.snapshot()` and `handle.event_stats()` expose current and
  peak entries and bytes, admissions, deliveries, diagnostic drops, critical
  gaps and invalidated backlog. They contain no payload or identifier.

Run `cargo test --locked --test events` and
`cargo test --locked --test session lifecycle::rest::routing::` for isolated
fixtures. For three fresh-process memory trials, run
`pwsh -NoProfile -File tests/events/measure-storm.ps1` from this directory.
The script observes the test process including its synthetic peer. Its
64 MiB peak and 16 MiB growth checks are regression bounds for this workload,
separate from live interoperability or production capacity qualification.

## Build and verify

Use rustup, a native toolchain for ring, and PowerShell 7.2 or newer. The transport tests use local TCP listeners and ephemeral certificates. From the repository root, run the same checks as [CI](.github/workflows/ci.yml).

```powershell
rustup toolchain install 1.99.1 --profile minimal --component rustfmt,clippy --no-self-update
cargo fetch --locked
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

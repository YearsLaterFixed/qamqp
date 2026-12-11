# QAMQP 1.0.1

- Advertise RabbitMQ consumer-cancellation notifications and handle broker
  `basic.cancel` without closing the channel. The existing `cancelled()` signal
  now also reports broker-initiated cancellation, after clearing consumption
  state. Applications remain responsible for recovery.
- Added focused RabbitMQ 3.10.8 and 4.4.1 exchange-declaration compatibility
  tests, covering their different unknown-type error scopes and valid fanout.
- Updated full-validation tests for RabbitMQ 4.4.1's 8192-byte minimum
  negotiated frame limit and asynchronous exclusive-queue cleanup.
- Replaced separate Qt 6.5.3 CI checks with existing Qt 6.12.1 full validation,
  removing separate Qt 6 coverage on Ubuntu and older Qt 6 coverage.
- Broker connection close now emits `disconnected()` on socket disconnection,
  rather than also during close handling. Applications previously observing two
  signals will receive one, later in the close sequence.
- Queue channel closure clears consumption state before `closed()`; callers can
  reopen and consume again. Direct `closed()` callbacks now observe a closed
  channel and a non-consuming queue.
- Made discard notification and frame dispatch safe against direct callbacks
  destroying queues, sibling handlers or the client; covered deferred deletion
  and authenticator lifetime regressions with ASan/UBSan gates.
- Documented exclusive `setAuth()` ownership and borrowed `auth()` access.
  Null input now warns and preserves the installed authenticator; reinstalling
  the same pointer is a no-op. Active authentication callbacks retain ownership
  until return, and missing internal authenticators fail the handshake safely.
- Corrected AMQP table numeric, floating-point and void encoding, and reject
  unsupported values or unsigned integers above the signed 64-bit maximum.
  Invalid publish headers report `EncodingFailed` without reserving writes.
- Initialized default-message redelivery state and updated protocol-support
  documentation and tutorial publish-admission handling.
- Updated CMake, qmake and public/runtime release metadata to 1.0.1 while
  retaining SONAME `libqamqp.so.1`.
- Added pinned Debian 13.8 Trixie amd64 / Qt 6.12.1 LTS validation alongside
  Qt 5.15.2 on Ubuntu 22.04. Evidence records exact SDK/image/package identities;
  historical 1.0.0 validation remains separate.
- Added six-stream real broker-restart, overflow-isolation and controlled
  write/heartbeat recovery gates, retaining the 100-cycle graceful reconnect
  soak and the generic 64-message / 4 MiB / 1 MiB bounded receive profile.
- Verified installed shared/static CMake and qmake consumers, public layout,
  SONAME 1 and unchanged 1.0.0 consumer binaries against the 1.0.1 source
  snapshot within each Qt/toolchain target.
- Added separate scheduled/started automatic-reconnect notifications, effective
  delay/pending-state getters, a one-based recovery-episode index and a lifetime
  automatic-attempt count. Episodes reset at AMQP open, not TCP connect.
- Centralized existing retry paths with cancellation and callback lifetime
  guards, preserving fixed/increasing delays without adding jitter. Disabling
  reconnect or explicitly disconnecting no longer leaves a stale retry active.
- Added saturating lifetime writer pressure/discard event counts and discarded
  writer-byte totals, updated before existing notifications. Deferred-publish
  reservations and explicit exchange cancellation are not transport discards.
- Documented per-stream transport/declaration/binding/consumption milestones
  separately from application-state recovery.
- Added `QAmqpQueue::discardedMessageCount()` and its `OverflowReason` overload
  for lifetime total/per-reason discard diagnostics. Counts update before the
  existing signal, saturate independently at the maximum unsigned 64-bit value,
  and do not reset on reconnect, reconsume, redeclaration, clear, purge or
  removal of the broker queue.
- Kept no-ack discard permanently non-requeueable and preserved all existing
  signal signatures, enum values, receive limits and overflow decisions.
- Documented generic application-owned asynchronous refresh after loss,
  including coalescing, obsolete-result rejection and object lifetime handling.
  Counters do not measure RSS or detect every possible source of lost state.
- These are additive non-virtual APIs with private storage; public object
  layout and SONAME 1 are unchanged.
- Reconnect jitter/backoff, correlated asynchronous per-publish outcomes and
  additional platform/architecture certifications remain deferred. No automatic
  replay of ambiguous writer-owned publishes or exactly-once guarantee is added.

# QAMQP 1.0.0

## Compatibility and Migration

- The shared-library ABI is version 1 (SONAME `libqamqp.so.1`). Rebuild consumers;
  do not replace an ABI-0 library in place while retaining old application binaries.
- `QAmqpQueue` no longer derives from `QQueue<QAmqpMessage>`. Use `size()`,
  `isEmpty()`, `head()`, `dequeue()` and `clear()`; inherited mutators are removed
  so callers cannot bypass byte accounting.
- `channelMax` and `heartbeatDelay` public properties/setters use signed 32-bit
  values and accept 0..65535. Invalid input is rejected before wire narrowing.
- Every `publish()` overload returns a local admission result:
  `AcceptedForWrite`, `Queued`, `RejectedLimit`, `NotConnected`, or
  `RejectedInvalid`. Handle rejection explicitly. Admission is not broker
  confirmation; publisher confirms remain a separate protocol mechanism.
- `publishRejected(error)`, `publishFailed(error)`, client write overflow/discard
  signals and `pendingPublishesCancelled(count, reservedBytes)` make rejection,
  permanent deferred failure, transport loss and explicit cancellation observable.
- `cancelPendingPublishes()` cancels only this exchange's deferred entries;
  destruction releases their reservations too. Neither retracts writer-owned bytes.
- AMQP short strings longer than 255 UTF-8 bytes are rejected, not truncated.
- Incoming supported method arguments and complete frames are validated before
  dispatch; unsupported methods/extensions are not implicitly accepted.

## Resource and Recovery Contract

Receive count/byte limits remain unlimited for compatibility. The individual
body cap defaults to 128 MiB. Configure `setMaxBufferedMessages()`,
`setMaxBufferedBytes()` and `setMaxMessageSize()` before consuming. Receive byte
accounting covers payloads, not an absolute allocator/RSS bound. Overflow drops
the incoming delivery and emits `messageDiscarded(deliveryTag, reason)` once.
Acknowledged consumers may explicitly reject/requeue it. `coNoAck` deliveries
cannot be broker-requeued; QoS alone is not a no-ack memory bound.

The application write budget defaults to 16 MiB. Deferred publishes are also
limited to 1000 entries / 16 MiB per exchange. Before admission, deferred entries
reserve twice their worst-case wire size at the 4096-byte AMQP minimum: retained
data and bounded encoding staging, including metadata and frame overhead.
This can reduce the largest admissible payload relative to wire-only accounting.
Nonfragmentable method/header frames must fit the applicable frame limit.
Queued bodies are reframed for the negotiated connection and FIFO is preserved
within an exchange/channel; no cross-thread or global cross-channel order is promised.

A separate fixed 64 KiB control reserve cannot be consumed by application data.
One asynchronous writer preserves partial frames and same-channel publish
sequences. Control-reserve exhaustion, socket-write failure and control-progress
expiry report `ResourceError` and abort; reconnect is scheduled when enabled.

Heartbeats are sent every half negotiated timeout. Inbound activity is tracked
with a monotonic clock; silence for the negotiated timeout reports
`ConnectionForcedError` and aborts. A negotiated zero disables heartbeat timers.
Closing/disconnect/new connection cleans old state. Partial inbound bodies are
released on reset. Retained named objects can be redeclared/rebound/reconsumed
after reconnect. Deferred publishes retain reservations for replay; writer-owned
bytes lost on disconnect are reported and not silently replayed. Exactly-once
delivery is not promised.

## Build and Distribution

Use the maintained CMake target `QAMQP::qamqp` through `add_subdirectory()` or
`find_package(QAMQP 1.0.0 CONFIG REQUIRED)`. Qt Core/Network dependencies and
shared-library definitions propagate to consumers. qmake remains supported.
Library version metadata is 1.0.0 even without Git or with unrelated Git tags.

Validated Linux baselines are Qt 5.15.2 / GCC 10.2.1 / C++11 and Qt 6.5.3
with its required compiler language level. RabbitMQ 3.13 is the integration
baseline. Historical platform claims are not fresh certification for this fork.

See [LICENSING.md](LICENSING.md) for inherited licensing/version discrepancies,
notices and distribution requirements. No wholesale MIT relicensing is claimed.
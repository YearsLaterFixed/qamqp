[![QAMQP CI](https://github.com/YearsLaterFixed/qamqp/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/YearsLaterFixed/qamqp/actions/workflows/ci.yml)

# QAMQP 1.0.1

An asynchronous Qt AMQP 0.9.1 client, maintained by
[YearsLaterFixed](https://github.com/YearsLaterFixed/qamqp), derived from
[mbroadst/qamqp](https://github.com/mbroadst/qamqp). RabbitMQ is the tested broker.

| Validation baseline | Coverage |
| --- | --- |
| 1.0.1 standalone validation: Debian 13.8 Trixie amd64, Qt 6.12.1 LTS, GCC 14.2.0 | All six suites, broker/TLS/failure recovery, sanitizers, 100-cycle soak, installed consumers and ABI compatibility |
| 1.0.1 standalone validation: Ubuntu 22.04 amd64, Qt 5.15.2, GCC 11.4.0 | The same standalone validation gates, including the legacy TLS runtime |
| Historical 1.0.0: Debian 11, Qt 5.15.2, GCC 10.2.1, C++11 | Original release baseline, preserved separately in the validation record |

Qt 6 uses its own required language level. Historical upstream platform claims
are not a fresh Windows/macOS certification. See [CHANGELOG.md](CHANGELOG.md)
before migrating from ABI 0, and [LICENSING.md](LICENSING.md) before distribution.
Examples are in [tutorials](tutorials).

## Testing

GitHub Actions runs separate broker-independent parser and channel-flow checks
on Qt 5.15.2. Both required full-validation targets start RabbitMQ 4.4.1 with
fresh TLS fixtures and run all six suites, including integration and six-stream
failure/recovery tests. Qt 6.12.1 parser/flow and package coverage is provided by
its full-validation job rather than separate jobs.

RabbitMQ 4.4.1 rejects negotiated frame limits below 8192 bytes. Applications
setting `frameMax` explicitly should use at least 8192 bytes with this broker.

The full release-validation matrix also configures a Linux amd64 target for
**Debian 13.8 Trixie + Qt 6.12 LTS (exact Qt 6.12.1)**. It builds Qt Core,
Network and Test from checksum-verified Qt Base sources in a digest-pinned
Debian image, using a fixed Debian package snapshot. Both full-validation
targets run all six suites, the 100-cycle multi-channel reconnect soak and
Git-free shared/static CMake and qmake consumers. The Trixie target additionally
runs parser/flow with ASan/UBSan and leak detection. The separate Ubuntu
sanitizer job uses the pinned Qt 5.15.2 SDK, checks and records
`qmake -query QT_VERSION`, and no longer relies on the runner's distro Qt.
CI no longer tests Qt 6.5.3 or Qt 6 on Ubuntu separately.

Standalone 1.0.1 source-snapshot checks passed on the two required environments
listed above; see [docs/VALIDATION.md](docs/VALIDATION.md). These results are
distinct from merged-commit and annotated-tag CI and do not certify another
architecture. Each run publishes the exact Qt patch, image identities, compiler,
architecture, Qt/TLS configuration, complete
installed package versions, test results and checksums. See
[docs/RELEASE.md](docs/RELEASE.md) for reproduction and required-check policy.

Build the library and all test targets out of tree with qmake:

```bash
mkdir -p build-qmake
cd build-qmake
qmake ../src/src.pro
make -j2
cd ..
for test in qamqpparser qamqpflow qamqpclient qamqpexchange qamqpqueue qamqpchannel; do
	mkdir -p "build-tests/$test"
	(cd "build-tests/$test" && qmake "../../tests/auto/$test/$test.pro" \
		"LIBS+=-L$PWD/../../build-qmake" && make -j2)
	done
	export LD_LIBRARY_PATH="$PWD/build-qmake${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

Run `tst_qamqpparser` and `tst_qamqpflow` without RabbitMQ. The other test
executables require RabbitMQ on `localhost:5672`; `tst_qamqpclient` TLS tests
also require a TLS listener on port 5671. The CI workflow shows the service
configuration and the RabbitMQ control wrapper needed by reconnect tests.
The reconnect cases are registered QtTest tests: one restarts the dedicated test
broker and verifies retained named channels, rebind/reconsume, and delivery;
another checks fixed-delay recovery from connection refusal. Run them only
against a disposable broker controlled by the test `rabbitmqctl` wrapper.
TLS tests require fresh fixtures instead of the legacy checked-in certificates:

```bash
bash tests/files/ci/generate-certificates.sh /tmp/qamqp-certificates
export QAMQP_TEST_CA_CERT=/tmp/qamqp-certificates/testca/cacert.pem
```

Mount that directory at `/certs` in the test broker. The generated server
certificate identifies `localhost` and `127.0.0.1`; tests explicitly verify the
peer and reject untrusted certificates and hostname mismatches without ignoring
SSL errors. Keys are ephemeral test fixtures, not production credentials. CI
generates them for every run and checks that all restored test names are
discoverable before executing the integration suites.
Receive-overflow integration tests exercise acknowledged and `coNoAck` consumers
through repeated count, payload-byte and body-size saturation/recovery cycles,
including empty and multi-frame deliveries, explicit reject/requeue, and
disconnect/reconsume. No-ack discard tests verify that no broker redelivery is
available. Separate broker tests distinguish local publish admission from
publisher confirmation and delivery. Controlled socket tests force stopped and
partial writes through 32 recovery cycles per deferred state, checking
metadata-inclusive accounting, per-exchange FIFO, frame integrity, control
traffic and event-loop progress. These deterministic regressions supplement,
but do not replace, longer-running release soak tests.

Build and install with CMake (QAMQP 1.0.0 and later):

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local
cmake --build build
cmake --install build
```

Consumers can use `find_package(QAMQP CONFIG REQUIRED)` and link the exported
`QAMQP::qamqp` target. Qt Core and Network are propagated as target dependencies.
The legacy qmake project remains supported.

For a vendored source checkout, use `add_subdirectory(third_party/qamqp)` and
link `QAMQP::qamqp` instead of maintaining another source list or library version.
Set `BUILD_SHARED_LIBS=ON` for the shared ABI-1 library or `OFF` for static linking.
Run the Git-free install/consumer gate with
`QAMQP_EXPECT_VERSION=1.0.1 bash tests/files/ci/check-release.sh /tmp/qamqp-package-check`.

Generate API reference from the repository root with `doxygen Doxyfile`.
The HTML entry point is `build/html/index.html`.

Incoming method validation covers connection start/secure/tune/open-ok/close,
channel open-ok/flow/close, exchange and queue replies, basic delivery/get/return,
consumer replies and broker cancellation, publisher acknowledgements,
confirm-select-ok, and transaction replies. Methods are validated for complete
arguments, bounded strings/tables,
defined packed bits, applicable value constraints, and no trailing arguments
before handlers can mutate state or emit application signals. Unsupported method
identifiers, wrong-direction methods, and malformed arguments are rejected with
`FrameError`; unimplemented protocol extensions are not implicitly accepted.

## Essential Contracts

- Configure credentials explicitly; keep each client and its channels on one event loop.
- Choose receive limits before consuming. No-ack discard cannot be requeued.
- Handle every publish admission result. Queued/written is not broker-confirmed.
- Rebuild ABI-0 consumers and update deployment for SONAME 1.
- Preserve the license/notice package and corresponding library source/build scripts.

<details>
<summary>Detailed buffering, threading and recovery contract</summary>

#### credentials
There is no default `guest`/`guest` credential. Call `setUsername()` and
`setPassword()` (or supply a `QAmqpAuthenticator` via `setAuth()`) before
connecting, or pass them in the connection URI.

`setAuth()` transfers exclusive ownership of a heap-allocated authenticator to
the client; do not pass stack, borrowed or independently shared objects. Replacing
it releases the previous authenticator (after any active authentication callback
returns). Passing `auth()` back is a no-op. Passing `nullptr` emits a warning and
preserves the current/default authenticator. `auth()` returns a borrowed pointer;
do not delete it or retain it after replacement or client destruction.

#### protocol limits
`QAmqpClient::channelMax()` and `heartbeatDelay()` expose signed 32-bit values
so setters can reject negative or above-range input before narrowing to the
unsigned 16-bit AMQP wire fields. Valid values are 0-65,535. Zero means
unlimited channels or disabled heartbeats, as defined by the protocol. Callers
should handle the setter's range contract and update code that stored these
properties as `qint16` to use at least `qint32`.

#### heartbeat liveness
After heartbeat negotiation, the client sends heartbeats every half timeout
and monitors inbound activity with a monotonic clock. Ordinary inbound traffic
counts as activity; peers do not need to send heartbeat frames while other
traffic is arriving. A negotiated zero disables both heartbeat timers.
If no inbound activity arrives within the negotiated timeout, the client aborts
the socket and emits `error(ConnectionForcedError)` with a receive-heartbeat
timeout description. Automatic reconnect schedules one pending attempt when
enabled, using the configured reconnect delay (or a one-second fallback).
Expiry checks run at most one second apart on the owning event loop. Closing,
disconnecting, and starting a new connection stop the old timers and invalidate
the old activity timestamp; a new negotiation starts a fresh deadline.

#### reconnect diagnostics and stream readiness

Automatic recovery exposes two distinct notifications:

- `reconnectScheduled(attempt, delayMs)` reports a pending retry, not a socket
  connection or a recovered stream.
- `reconnectAttemptStarted(attempt, delayMs)` reports entry into the automatic
  attempt, immediately before socket initiation. Its lifetime counter and
  episode index are already updated. The delay is the original scheduled
  interval, not time actually elapsed.

`isReconnectScheduled()` distinguishes a pending zero-delay retry from no
pending retry. `scheduledReconnectDelay()` returns its effective interval in
milliseconds, or zero when none is pending. `reconnectAttempt()` is the last
started automatic attempt's one-based index in this recovery episode; it is
zero initially and resets only after AMQP open succeeds, **not** on TCP connect.
`reconnectAttemptCount()` is the lifetime number of automatic attempts entered.
Explicit `connectToHost()` calls are not automatic attempts and do not increment
either count.
The episode index and lifetime attempt count independently saturate at
`2^64 - 1` rather than wrapping.

Notifications run from event-loop callbacks, outside protocol-decoding and
writer call stacks. A scheduled report cancelled before delivery is suppressed;
if a zero-delay timer fires first, its scheduled report still precedes its
attempt-started report. Same-thread slots can run directly when a notification
is emitted. They may disable reconnect, explicitly disconnect/abort, initiate
an explicit connection, or destroy the client. A start vetoed by such a callback
remains counted, but does not initiate the automatic socket connection.
Use context-bound connections and keep callbacks on the client's event loop.

There is at most one pending automatic retry. Disabling reconnect cancels it;
reenabling alone does not revive it. Explicit disconnect/abort also suppresses
further retries from that connection until another explicit `connectToHost()`.
A new explicit connection supersedes a pending retry. The existing fixed and
increasing delay policies are unchanged, including TCP-connect backoff reset,
zero-delay forced-close retries and heartbeat/writer one-second fallbacks or
minimums. No jitter is added; use the reported effective interval rather than
assuming every failure path uses the configured fixed delay verbatim.

When enabled and allowed, socket errors, receive-heartbeat timeout, control
writer failure, and a broker `connection.close` with `ConnectionForcedError`
schedule a retry. Other broker connection-close errors do not themselves schedule
one, though an independently reported socket error can do so. Observe the error
and retry notifications and arrange application intervention if no retry is
scheduled; do not assume every protocol error will recover automatically.

For a broker connection close, `disconnected()` is emitted when the socket
disconnects, rather than both during close handling and on socket disconnect.
This changes the timing and count for callers that observed both notifications
in earlier versions. Disconnect handlers should still be idempotent.
To reconnect explicitly in response, queue the `connectToHost()` call for the
next event-loop turn rather than invoking it directly inside `disconnected()`.

Transport readiness is not application readiness. Track each stream separately
through client `connected()` (AMQP open), exchange/queue `declared()`, queue
`bound()` and `consuming()`, using the application's declaration/binding order.
The application remains responsible for its declaration/binding/consumption
recovery sequence; there is no aggregate stream-ready notification. Even
`consuming()` does not prove that stale application state has been reconciled;
apply the loss-recovery contract below.

Observe queue and exchange `error()` and `closed()` signals even if the client
remains connected. Mark the affected stream unavailable, correct the cause,
and rebuild its declaration, binding and consumption state. Queue consumption
and channel-open state are cleared before `closed()` is emitted, so the queue
can be reopened and consumed again. This changes the state visible to direct
`closed()` callbacks compared with earlier versions. An `error()` callback
precedes completion of the close handshake; wait for `closed()` before recovery.

On brokers supporting consumer-cancellation notifications, including RabbitMQ,
QAMQP also emits `cancelled(tag)` when the broker cancels a consumer, for example
after queue deletion. `isConsuming()` is false
and the consumer tag is cleared before the signal; the connection and channel
may remain open. The signal does not identify the cause or establish whether
the queue still exists: `isDeclared()` is not a broker existence check.
Applications should mark the stream unavailable and decide when to redeclare,
rebind and consume again. No automatic recovery is performed. The AMQP
client-properties `capabilities` key is reserved for protocol negotiation; a
custom property with that name is ignored on the wire and produces a warning.

#### lifetime writer diagnostics

`writeQueueOverflowCount()` counts existing `writeQueueOverflow(attemptedBytes)`
pressure events, not unique rejected messages or every `RejectedLimit` result.
Retrying admission can produce another event. `writeQueueDiscardCount()` counts
positive `writeQueueDiscarded(discardedBytes)` events, and
`discardedWriteBytes()` sums their reported byte amounts. Values update before
the corresponding existing signal and independently saturate at `2^64 - 1`.
Like `reconnectAttemptCount()`, they start at zero per client object, survive
reconnect and have no reset API.

Discarded writer bytes include application frames already handed to Qt but not
reported written, plus remaining writer-owned application data. They exclude
the control reserve, exchange-owned deferred publishes, explicit pending-publish
cancellation, broker-side loss and total network traffic. They are not payload,
RSS or broker-delivery measurements. `bufferedWriteBytes()` retains its existing
reservation/backlog meaning and exclusions; it is not a lifetime counter.

#### thread affinity
A `QAmqpClient`, and every channel, exchange and queue it creates, must be used
from the thread that owns the client's event loop. Most of the API is invoked
directly rather than through queued signal/slot connections, so calling it from
another thread is not safe. Use one `QAmqpClient` per thread rather than sharing
a single client.

#### message buffering
`QAmqpQueue` buffers delivered messages in memory. Configure limits before
consuming when the application has a memory budget:

```cpp
queue->setMaxBufferedMessages(100);
queue->setMaxBufferedBytes(16 * 1024 * 1024);
queue->setMaxMessageSize(8 * 1024 * 1024);
```

A zero message-count or byte limit means unlimited. The default count and byte
limits are unlimited for compatibility; the default individual message limit is
`AMQP_MESSAGE_MAX` (128 MiB). Configure `maxMessageSize` lower for constrained
devices. The queue accounts queued and reassembling payload bytes when deciding
whether to accept another message.

When a limit is exceeded, the incoming message is discarded and
`messageDiscarded(deliveryTag, reason)` is emitted; the library does not silently
drop it. With acknowledged consumption, the application can use the delivery tag
to choose whether to reject or requeue it. With `coNoAck`, the broker has already
auto-acknowledged the delivery, so it cannot be redelivered. QoS/prefetch does not
bound memory for `coNoAck` consumers. Drain the queue promptly with `dequeue()`;
`QAmqpQueue` no longer publicly inherits `QQueue` so callers cannot bypass byte
accounting through inherited mutators.

#### discard diagnostics and application recovery

`discardedMessageCount()` returns the queue object's lifetime number of
reported overflow discards. `discardedMessageCount(reason)` counts only that
`OverflowReason`; `NoOverflow` returns zero. Both counts are updated **before**
`messageDiscarded(deliveryTag, reason)` is emitted, once per discarded delivery,
not per body frame or payload byte. This includes empty deliveries and the
protocol-level body-size cap. Counts start at zero and survive reconnect,
cancel/reconsume, redeclaration, removal, purge and `clear()` on the same
object. Only a new queue object starts a new lifetime; removing/recreating a
broker queue does not necessarily create a new client-side object.

Discard state and counters are committed before notification. A direct
`messageDiscarded` callback may destroy its queue or parent client; dispatch stops
using destroyed objects and skips sibling handlers destroyed by the callback.
Prefer `deleteLater()` when tearing down objects during event processing, and
do not access an object after deleting it in application callbacks.

Each unsigned 64-bit count independently saturates at `2^64 - 1`; it never
wraps. After saturation the total need not equal the sum of the reason counts.
Counters are diagnostics, not byte/RSS measurements or a complete loss ledger:
partial delivery lost on disconnect, application clearing and broker-side loss
are not overflow events. There is no counter reset API.

For `coNoAck`, a reported discard is permanent from the broker's perspective.
Do not try to reject/requeue its delivery tag. Identify the affected stream
using the emitting queue's `name()`, `channelNumber()` and an application-owned
stream identity; delivery tags can repeat after reconnect and across channels.
Mark affected application state stale and decide whether/how to fetch a usable
snapshot or otherwise recover it. Neither QoS/prefetch nor a successful
transport reconnect restores lost state.

The following application-side example coalesces refresh requests per stream.
Use one derived `LossRecovery` instance per queue and parent it to the
application owner. Its three virtual hooks are **application functions**, not
QAMQP APIs. `requestSnapshot()` must be nonblocking, enforce a timeout and
invoke its completion exactly once on this event loop, including on failure
or cancellation. `usable` means a validated snapshot exists, not merely an HTTP
success status. `applySnapshot()` must validate and reconcile snapshot/live
event ordering according to the application's service contract, returning
false if freshness cannot be established. It is never called for an obsolete
generation or a destroyed queue.

```cpp
#include <qamqpclient.h>
#include <qamqpqueue.h>
#include <QByteArray>
#include <QDebug>
#include <QPointer>
#include <QTimer>
#include <functional>

class LossRecovery : public QObject
{
public:
    using Completion = std::function<void(bool usable, const QByteArray &snapshot)>;

    LossRecovery(QAmqpClient *client, QAmqpQueue *queue,
                 const QString &stream, QObject *owner)
        : QObject(owner), queue_(queue), stream_(stream), timer_(this)
    {
        timer_.setSingleShot(true);
        timer_.setInterval(0);
        connect(&timer_, &QTimer::timeout, this, &LossRecovery::refresh);
        connect(queue, &QAmqpQueue::messageDiscarded, this,
                [this](qlonglong tag, QAmqpQueue::OverflowReason reason) {
            qWarning() << stream_ << "queue" << queue_->name()
                       << "channel" << queue_->channelNumber()
                       << "discarded delivery" << tag << "reason" << reason
                       << "total discarded" << queue_->discardedMessageCount();
            invalidateState();
        });
        connect(client, &QAmqpClient::disconnected, this, [this] { invalidateState(); });
        connect(queue, &QAmqpQueue::cancelled, this, [this] { invalidateState(); });
        connect(queue, &QObject::destroyed, this, [this] { invalidateState(); });
        connect(queue, &QAmqpQueue::consuming, this, [this] { retryRefresh(); });
    }

    void invalidateState()
    {
        ++generation_;
        stale_ = true;
        timer_.start();
    }

    void retryRefresh()
    {
        if (stale_)
            timer_.start();
    }

protected:
    virtual void markStateStale() = 0;
    virtual void requestSnapshot(Completion complete) = 0;
    virtual bool applySnapshot(const QByteArray &snapshot) = 0;

private:
    void refresh()
    {
        if (!stale_)
            return;
        QPointer<LossRecovery> self(this);
        markStateStale();
        if (!self || pending_ || !queue_ || !queue_->isConsuming())
            return;
        pending_ = true;
        const quint64 generation = generation_;
        requestSnapshot([self, generation](bool usable, const QByteArray &snapshot) {
            if (!self)
                return;
            self->pending_ = false;
            if (generation != self->generation_ || !self->queue_ ||
                !self->queue_->isConsuming()) {
                self->retryRefresh();
                return;
            }
            if (!usable) {
                qWarning() << self->stream_ << "refresh failed; state remains stale";
                return;
            }
            const bool applied = self->applySnapshot(snapshot);
            if (!self)
                return;
            if (generation != self->generation_ || !self->queue_ ||
                !self->queue_->isConsuming()) {
                self->retryRefresh();
                return;
            }
            if (applied)
                self->stale_ = false;
            else
                qWarning() << self->stream_ << "snapshot ordering unresolved; state remains stale";
        });
    }

    QPointer<QAmqpQueue> queue_;
    QString stream_;
    QTimer timer_;
    quint64 generation_ = 0;
    bool stale_ = false;
    bool pending_ = false;
};
```

Install the observer before consuming, with the receive limits configured
above. The application still drains deliveries and redeclares/rebinds/reconsumes
after reconnect using the existing signals. `consuming` only gates when a
refresh can start; it does not mean state is fresh. Call `invalidateState()`
when other application evidence indicates stale state, and `retryRefresh()`
under an application-chosen retry/backoff policy after a failed or unusable
refresh. A new discard while a request is pending invalidates its generation;
its completion is ignored and at most one replacement request is scheduled.
Context-bound timers/connections and weak pointers prevent late completion
from accessing a destroyed observer or queue. Keep all objects and completion
callbacks on the client's event loop; do not enter a nested wait.

A generation check prevents known obsolete refresh results from being applied,
but cannot supply missing service-side ordering/version information. A next
delivery or successful REST call alone is not proof of fresh application state.
Snapshot/event reconciliation, retry, duplicate handling and any
application-specific resynchronization remain outside QAMQP; the library sends
no application recovery messages.

#### publish buffering and delivery
`QAmqpExchange::publish()` returns a `PublishResult` describing local admission:
`AcceptedForWrite`, `Queued`, `RejectedLimit`, `NotConnected`, or `RejectedInvalid`. `Queued` and
`AcceptedForWrite` do not mean the broker received or accepted the message; use
publisher confirms when broker acknowledgement is required. A deferred publish
queue is limited to 1,000 messages or 16 MiB of conservative reserved data per
exchange. The client also bounds its asynchronous write backlog; its default
budget is 16 MiB and can be changed with `QAmqpClient::setMaxWriteQueueBytes()`.
Setting the client budget to zero disables application publishes, not control traffic. Exceeding either limit is
reported to the caller instead of silently dropping a publish. Writes are
drained asynchronously, so a slow peer does not block the Qt event loop.
Protocol traffic has a separate, fixed 64 KiB reserve; it is not included in
`bufferedWriteBytes()` or the application write budget. Both budgets include
their corresponding bytes already handed to Qt but not yet reported written.
One socket writer finishes partial frames before switching traffic. Heartbeats
and eligible traffic on other channels may pass queued publishes at complete
frame boundaries; same-channel methods retain their ordering behind an admitted
publish's method/header/body sequence. FIFO is preserved for queued publishes.
An exhausted control reserve, failed socket write, or pending control traffic
without control-byte progress for 30 seconds (or the negotiated heartbeat
timeout, if shorter) emits `error(ResourceError)` and aborts the connection.
Automatic reconnect is scheduled when enabled. Control priority cannot make a
stalled peer drain, and never introduces blocking writes or unbounded buffering.
Short strings exceeding 255 UTF-8 bytes are rejected before admission, without
truncation or a write reservation. Invalid publishes return `RejectedInvalid`
and emit `publishRejected(InvalidShortString)` for oversized short strings or
`publishRejected(EncodingFailed)` for unsupported table values.
RabbitMQ table integers are signed: unsigned values up to the signed 64-bit
maximum are encoded without loss; larger unsigned 64-bit values are rejected.
Invalid table arguments in declarations and bindings emit client `FrameError`.
Deferred publishes retain their payload and serialized method/header frames,
not body frames built for an earlier connection. Admission reserves twice the
worst-case wire size at the AMQP minimum frame limit (4096 bytes, including
eight-byte frame overhead): one copy for retained data and one for bounded
serialization staging. This conservative charge counts against both the client
budget and the per-exchange deferred-byte limit. It can reduce the maximum
admissible payload compared with a wire-only budget.
Body frames are rebuilt for the current negotiated limit before transfer to
the writer; unused reservation is released during that transfer. Nonfragmentable
method/header frames must fit the conservative limit before a publish is queued,
or the current limit for an immediately written publish. Otherwise admission
returns `RejectedLimit` and emits `publishRejected(FrameSizeLimitExceeded)`.
An unexpected permanent framing/encoding failure of an already queued entry
releases its reservation and emits `publishFailed(error)` once. Transient
disconnection keeps a deferred entry reserved for replay. Once ownership has
transferred to the writer, transport failure is reported through client errors
and `writeQueueDiscarded`; those bytes are not retained for replay. Neither
replay nor local admission implies exactly-once delivery or broker confirmation.
`cancelPendingPublishes()` explicitly cancels only this exchange's deferred
publishes, returns their count, and emits
`pendingPublishesCancelled(count, reservedBytes)` once when that count is nonzero.
Calling it again on an empty queue returns zero without emitting a notification.
Cancellation releases the corresponding client budget immediately, but cannot
retract publishes already admitted to the socket writer or delivered to a broker.
Destroying an exchange also releases its remaining deferred reservations without
changing another exchange's reservations or the writer backlog. Deferred entries
and their reservations remain intact across disconnect/reset until replay,
explicit cancellation, or exchange destruction.

</details>

## Release Verification

The release gates build Git-free source archives with CMake and qmake, install
shared/static packages into clean prefixes, run external consumers, inspect
version/SONAME and notice contents, and collect sanitizer and reconnect-soak
evidence. See [docs/RELEASE.md](docs/RELEASE.md) for the exact commands and gates.
Release assets carry checksums; use the tagged source and record its commit.

Version 1.0.1 adds lifetime queue-discard, automatic-reconnect and writer
diagnostics without changing public object layout or SONAME 1. Counters do not
prove complete application-state recovery or measure allocator RSS.
Opt-in reconnect jitter/backoff, correlated asynchronous per-publish outcomes,
and new platform/architecture certifications remain deferred. Existing publish
admission/aggregate-confirm semantics and application-owned retry/reconciliation
policies are unchanged.

<details>
<summary>Inherited protocol-method reference</summary>

This reference describes the inherited API surface, not certification of every
authentication mechanism or broker extension. The validation and migration
contracts above take precedence over historical platform/support claims.

### AMQP Support

#### connection
| method | supported |
| ---    | ---       |
| connection.start      | ✓ |
| connection.start-ok   | ✓ |
| connection.secure     | X |
| connection.secure-ok  | X |
| connection.tune       | ✓ |
| connection.tune-ok    | ✓ |
| connection.open       | ✓ |
| connection.open-ok    | ✓ |
| connection.close      | ✓ |
| connection.close-ok   | ✓ |

#### channel
| method | supported |
| ------ | --------- |
| channel.open          | ✓ |
| channel.open-ok       | ✓ |
| channel.flow          | ✓ |
| channel.flow-ok       | ✓ |
| channel.close         | ✓ |
| channel.close-ok      | ✓ |

#### exchange
| method | supported |
| ------ | --------- |
| exchange.declare      | ✓ |
| exchange.declare-ok   | ✓ |
| exchange.delete       | ✓ |
| exchange.delete-ok    | ✓ |

#### queue
| method | supported |
| ------ | --------- |
| queue.declare         | ✓ |
| queue.declare-ok      | ✓ |
| queue.bind            | ✓ |
| queue.bind-ok         | ✓ |
| queue.unbind          | ✓ |
| queue.unbind-ok       | ✓ |
| queue.purge           | ✓ |
| queue.purge-ok        | ✓ |
| queue.delete          | ✓ |
| queue.delete-ok       | ✓ |

#### basic
| method | supported |
| ------ | --------- |
| basic.qos             | ✓ |
| basic.consume         | ✓ |
| basic.consume-ok      | ✓ |
| basic.cancel          | ✓ |
| basic.cancel-ok       | ✓ |
| basic.publish         | ✓ |
| basic.return          | ✓ |
| basic.deliver         | ✓ |
| basic.get             | ✓ |
| basic.get-ok          | ✓ |
| basic.get-empty       | ✓ |
| basic.ack             | ✓ |
| basic.reject          | ✓ |
| basic.recover         | X |

#### tx
| method | supported |
| ------ | --------- |
| tx.select             | X |
| tx.select-ok          | X |
| tx.commit             | X |
| tx.commit-ok          | X |
| tx.rollback           | X |
| tx.rollback-ok        | X |

#### confirm
| method | supported |
| ------ | --------- |
| confirm.select        | ✓ |
| confirm.select-ok     | ✓ |

</details>

## Credits

* Thanks to [Alexey Shcherbakov](https://github.com/fuCtor) for the original implementation (2012-2014).
* Thanks to [Matt Broadstone](https://github.com/mbroadst) for upstream maintenance and feature development (2014-2015).

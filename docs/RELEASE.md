# Release Verification

Current release: **1.0.1**, shared-library ABI **1**. The required full-validation
targets are listed below. Debian 11 / GCC 10.2.1 / C++11 is historical 1.0.0
evidence. RabbitMQ 4.4.1 is the pinned live broker baseline. Do not equate local
admission with broker confirmation.

The targeted broker-compatibility CI jobs also exercise RabbitMQ 3.10.8 and
4.4.1 with Qt 5.15.2. An unknown exchange type closes the connection with
`COMMAND_INVALID` (503) on 3.10.8, while 4.4.1 closes the channel with
`PRECONDITION_FAILED` (406). Applications should handle the corresponding
client or exchange error rather than assuming a single scope. RabbitMQ 4.4.1
also rejects negotiated frame limits below 8192 bytes; applications explicitly
setting a smaller limit must use at least 8192 bytes with this broker. Broker
connection close now emits `disconnected()` on socket disconnection rather than also during
close handling. This changes notification timing and removes the duplicate
emission seen previously; make disconnect handlers idempotent. The focused checks
include valid fanout declarations, channel-error observability and six-stream recovery.
They are not full certification of RabbitMQ 3.10.8 or of a particular Erlang or
production deployment. See the README for reconnect triggers and channel-close
recovery.

Local RabbitMQ 3.10.8 testing with Qt 5.15.2 and Qt 6.12.1 covered both
six-stream restart profiles (three broker restarts and 72 deliveries per
profile). Broker-side counts confirmed one consumer per queue at each restart
readiness point. Before the channel-close and disconnect changes, Qt 6.12.1
also passed a 100-cycle graceful reconnect soak and six overflow-isolation
cases. The stock image used Erlang/OTP 25.1.1, not the production 25.2.3;
these results do not certify the production combination. Controlled writer and
heartbeat failures were also tested using a synthetic peer, not the broker.

## Required Full-Validation Targets

The configured release matrix retains Qt 5.15.2 on Ubuntu 22.04 and adds
**Debian 13.8 Trixie + Qt 6.12 LTS, pinned to Qt 6.12.1, Linux amd64**.
The historical Debian 11 / GCC 10.2.1 results remain separate evidence, not a
description of the Ubuntu runner. The Qt 6.12.1 full-validation job covers
parser/flow and package checks in place of separate Qt 6.5.3 jobs; CI no longer
has separate Qt 6 coverage on Ubuntu or on older Qt 6 versions. Release
validation covers the full run on the release commit and tag. Other CPU
architectures, GUI stacks and deployment images are not certified by the amd64
container.

The [SDK Dockerfile](../tests/files/ci/Dockerfile.qt612) pins the Debian
platform image digest, package snapshot (2026-12-08) and Qt Base 6.12.1 source
SHA-256. It builds a release/shared, headless Qt SDK with Core, Network, Test,
qmake and linked OpenSSL support. The build verifies `/etc/os-release`,
`/etc/debian_version` (13.8) and the installed Qt version; a missing artifact,
checksum mismatch or different distro is a failure, not a fallback target.
The pinned RabbitMQ 4.4.1 image is also selected by its amd64 manifest digest.

The official Qt 5.15.2 binary SDK needs OpenSSL 1.1; Ubuntu 22.04's OpenSSL 3
alone does not satisfy its TLS ABI. The legacy validation job installs only
`libssl1.1=1.1.1f-1ubuntu2.24` from Ubuntu's signed `focal-updates` repository,
using a job-local source list without changing the runner's configured sources.
Its exact installed version and Qt TLS build/runtime versions are recorded.
This isolated legacy-test dependency is not a production deployment recommendation.
The standalone Ubuntu ASan/UBSan job installs the same pinned Qt 5.15.2 SDK with
`install-qt-action`, removes the unpinned `qtbase5-dev` dependency, and records
the checked `qmake -query QT_VERSION` value in its uploaded artifact. The Trixie
full-validation run executes its sanitizer suites using the pinned Qt 6.12.1
SDK and records that queried version in its environment evidence.

Provisioning requires access to Docker Hub, the Debian snapshot archive and
the public Qt source mirror (plus Ubuntu's archive for the legacy TLS runtime).
No commercial SDK credentials are required.
Qt is built with its open-source license acceptance; its licenses and any
redistribution obligations still apply if distributing this SDK image.
Only generic source archives and validation logs are uploaded, not the SDK
image, ephemeral TLS private keys or local planning material.

Build the SDK on a Linux Docker host:

```bash
docker build --platform linux/amd64 -f tests/files/ci/Dockerfile.qt612 \
  -t qamqp-release-qt612 tests/files/ci
docker image inspect qamqp-release-qt612
```

The workflow shows the full invocation: start a disposable TLS-enabled broker,
provide a `rabbitmqctl` wrapper targeting that broker, and run
`bash tests/files/ci/run-release-tests.sh /path/to/empty-output` on the selected
target. The script tests the Git-free archive of **HEAD**, not uncommitted
changes. Its required environment is:

- `QAMQP_EXPECT_QT`: exact Qt patch (`5.15.2` or `6.12.1`).
- `QAMQP_EXPECT_VERSION`: independently expected release version (`1.0.1`).
- `QAMQP_BROKER_CONTAINER`, `QAMQP_BROKER_IMAGE`: disposable broker name and
  digest-pinned image reference.
- `QAMQP_EXECUTION_IMAGE`: built SDK image content ID, or native runner identity.
- `QAMQP_TEST_CA_CERT`: freshly generated trusted CA fixture path.
- For Trixie: `QAMQP_EXPECT_DEBIAN=13.8`, `QAMQP_RUN_SANITIZERS=1`.

The test environment needs the Docker CLI/socket for the existing broker
restart test. Mount source read-only and use an empty output path outside it.
Run only against a disposable broker; the tests stop/start its RabbitMQ app.

Evidence includes source commit; execution and broker image identities; distro
and point release; CPU architecture; compiler/C++ mode; CMake/qmake; Qt
shared/static and debug configuration; TLS backend and OpenSSL build/runtime;
Qt source checksum and configure summary; and the full `dpkg-query` package,
version and architecture inventory after provisioning. XML/text results,
function-discovery lists, build/package/sanitizer logs, soak results, the tested
source archive and SHA-256 checksums are uploaded even when a test fails.
Missing test functions, duplicate function/data rows, skipped tests and
unexpected expected-failure results fail full validation. Separate broker-failure,
overflow-isolation and controlled-recovery summaries retain the scenario metrics
alongside the complete XML/text logs. Do not substitute logs from an earlier commit.

Maintainers must require both `Full release validation` matrix checks
(Qt 5.15.2 / ubuntu-22.04 and Qt 6.12.1 / debian-13.8-amd64) in branch
protection or the release ruleset, along with the retained parser/flow,
package and sanitizer checks. Repository policy is a maintainer setting;
adding workflow jobs alone does not configure branch protection.

## Reproducible Package Gate

```bash
QAMQP_EXPECT_VERSION=1.0.1 bash tests/files/ci/check-release.sh /tmp/qamqp-package-check
```

Use an empty output path outside the source tree. The gate copies the source
without Git metadata or local planning files, builds and installs shared/static
CMake libraries, executes clean additive-API consumers, checks SONAME 1 and
packaged license/provenance and release/validation documents, and
builds/regenerates/installs qmake twice without generated-source duplication.
Library source and build directories are temporarily moved out of their original
paths while external consumers configure, compile and run. Dynamic-loader traces
must resolve QAMQP to the installed prefix; the static consumer must not load a
shared QAMQP library. The expected version is checked independently against qmake
metadata, installed headers, CMake's exact package version and Git-free runtime
metadata. It is not inferred from the source under test.
The release CI runs this gate against an extracted source archive, not just a
developer checkout. Version 1.0.1 is declared independently of Git tags; the
compatibility baseline below intentionally remains 1.0.0.

### Same-Toolchain 1.x Compatibility

The package gate also runs `tests/files/ci/check-abi.sh` against the installed
shared library. It requires `abigail-tools`, binutils, CMake, curl and the same Qt
SDK/compiler used for the release under test. CMake builds retain DWARF information using
`RelWithDebInfo`. The immutable 1.0.0 baseline is:

- Commit: `87f8868992f2137cb9112266530b3efb1d7a526c`.
- Archive: `https://codeload.github.com/YearsLaterFixed/qamqp/tar.gz/87f8868992f2137cb9112266530b3efb1d7a526c`.
- SHA-256: `4bb30ca024cff6b631fe6eb6e6bc946f4d902ab8061a1f4ffe04db76bf5d634e`.

The archive checksum is mandatory, including when `QAMQP_ABI_BASELINE_ARCHIVE`
supplies a locally cached copy. Network/checksum failures are errors; there is no
movable-branch fallback. The baseline is rebuilt within each release target's
Qt/toolchain target, never substituted across Qt majors.

Libabigail compares the public-header ABI, including existing virtual interfaces,
while permitting added symbols and excluding private implementation types.
Symbol selection covers QAMQP APIs, not incidental Qt/STL template exports.
Compiler-emitted `QList<QAmqpExchangePrivate::PendingPublish>` and Qt-internal
`QHashPrivate` methods are explicitly excluded; a QAMQP template argument alone
does not make a Qt implementation helper public library API.
Separate probes compare public object sizes/alignment. Export reports check all
new diagnostic getters/signals, and header diffs are retained for review.
A distinct old-API source is compiled and linked only against installed 1.0.0.
Its binary hash must remain unchanged while it runs first against 1.0.0 and then
against the release under test; loader traces prove which `libqamqp.so.1` was used.
The new-API consumer is never reused as that old binary.

ABI reports, layout/symbol/header comparisons, loader traces, baseline identity
and old-binary checksums are retained with CI evidence. Any removed/incompatible
public ABI, layout change, wrong loaded library or SONAME change fails the gate.
This is same-toolchain Linux shared-library compatibility evidence, not a promise
of compatibility across Qt majors, compilers or unrelated platforms.

## Runtime Gates

- Run every parser/flow case on Qt 5 and Qt 6.
- Run all four broker suites on the disposable TLS-enabled broker. The client
  suite restarts that broker; do not point it at a shared service.
- Run parser/flow and the broker-independent client authenticator ownership,
  null-input and callback tests with AddressSanitizer and UndefinedBehaviorSanitizer,
  including leak detection. A sanitizer report is a failure, not a suppressible test result
  unless a narrowly documented third-party issue is independently established.
- Run at least 100 multi-channel connect/redeclare/rebind/reconsume/delivery
  cycles. Record elapsed time, cycle count, traffic and final buffer/object
  counters. Queued payload, write and control accounting must return to baseline;
  retained channel objects and channel numbers must not grow per cycle.
- Separately run `multiStreamBrokerRestart`: each profile performs three actual
  disposable-broker `stop_app` / `start_app` cycles with six durable no-ack
  queues. Wait for all six bindings and consumers before publishing, and verify
  delivery to every stream after each restart. Check the broker reports exactly
  one consumer per queue at each readiness point. Replace delivery observers between
  failures and reject duplicate callbacks or growth in retained objects/channels.
  This is not the graceful 100-cycle soak.
- Run `multiQueueOverflowIsolation` with independent small count, byte and body
  boundaries, plus the generic bounded profile: **64 messages, 4 MiB payload per
  queue, 1 MiB per message, 4 MiB client write budget**. Rotate the overflowing
  stream across six durable no-ack queues while the other five keep receiving.
  Verify the emitting queue, delivery tag, exact reason/counters, absence of
  no-ack redelivery, and resumed delivery to every stream.
- Run `sixStreamControlledRecovery` for three stopped-control-writer failures
  and three partial-writer/receive-heartbeat expiries with six consuming queues.
  The controlled peer deliberately rejects one binding after transport recovery;
  that stream is not ready until its channel is reopened and binding/consumption
  succeeds. Check partial incoming body/frame cleanup without an overflow count,
  exact abandoned writer bytes, automatic retry counts and stable identities.
  These deterministic socket cases do not replace real broker-failure evidence.
- For each scenario retain cycles or rotated streams, delivered messages/payload
  bytes, elapsed time, discard/reconnect counters and final buffers. Verify bounded
  accounting, event-loop timer progress and return to quiescent baselines.

These are reproducible regression/soak gates, not a claim that allocator RSS must
be perfectly flat or that every deployed broker/platform is certified.

## Licensing and Source Distribution

The root `LICENSE` is retained unchanged. `COPYING.LESSER` supplies the referenced
LGPL 2.1 text; `LICENSING.md` records the inherited discrepancy and provenance.
`LICENSES/MIT-historical.txt` preserves the old notice without electing MIT for
the current project. All are installed by CMake/qmake and included in archives.
Existing copyright and warranty notices remain intact. New fork attribution is
limited to files actually changed by this fork, with a dated modification notice.

## Release Provenance

The release process validates the merged commit and annotated `v1.0.1` tag
with the core, package, sanitizer and soak gates. Release assets include the
source archive, checksums and validation evidence. An annotated tag is the
minimum; do not claim a signed tag without a signature.
Do not silently rewrite an already published release or claim license ambiguity
has been resolved by including multiple license texts.

The full runner verifies the independently expected version, reproducible
Git-free archive bytes and, on tag runs, an annotated version-matching tag
pointing to the checked-out commit. Archives exclude local logs and backup,
patch-original and rejected-patch files. Release review covers source,
installed documents and evidence for private or application-identifying content;
automated archive exclusions do not replace that review.

Release assets, not committed documentation, carry the merged commit, tag/ref,
CI run URL/attempt, exact environment inventory and SHA-256 checksums.
Standalone source-snapshot results and tagged-commit CI are distinct evidence;
each retains its own source identity and must not be relabeled as the other.
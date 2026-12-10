# QAMQP Validation Records

## 1.0.1 Standalone Validation - 2026-12-08

A standalone, Git-free 1.0.1 source snapshot was checked on both required
Linux amd64 targets, independently of any application repository:

| Environment | Full suites | ASan/UBSan parser + flow (qmake Qt) | Graceful reconnect soak |
| --- | --- | --- | --- |
| Debian 13.8 Trixie, Qt 6.12.1 LTS, GCC 14.2.0 | 338 passed | 149 passed (6.12.1) | 100 cycles, 1800 messages |
| Ubuntu 22.04, Qt 5.15.2, GCC 11.4.0 | 338 passed | 149 passed (5.15.2) | 100 cycles, 1800 messages |

No failures, skips, expected failures or duplicate test/data rows were accepted.
The standalone sanitizer job now installs the official Qt 5.15.2 SDK and
records/checks `qmake -query QT_VERSION`; the Trixie sanitizer run uses the
same pinned Qt 6.12.1 SDK as its full-validation target.
Both environments used RabbitMQ 3.13.7 and fresh verified localhost TLS fixtures.
Each broker-failure profile completed three actual stop/start cycles with all
six durable no-ack queues consuming again before delivery. Independent small and
64-message / 4 MiB-per-queue / 1 MiB-per-message cases exercised overflow reasons.
Controlled six-stream cases covered stopped/partial writes, heartbeat expiry,
binding failure after transport recovery, partial-body cleanup and observer
lifetime. Final payload/writer/control accounting returned to its expected
baseline without retained object/channel growth; no allocator RSS cap is claimed.

Git-free shared/static CMake and qmake installation/consumers passed with version
1.0.1 and SONAME `libqamqp.so.1`. Same-toolchain comparisons to immutable 1.0.0
verified public ABI/layout, and an unchanged old-API binary ran against both the
baseline and 1.0.1 snapshot with inspected loader paths. Independent version/checksum
and deliberately incompatible object-layout/virtual-interface cases were rejected.
License/provenance and release/validation documents were checked in install trees.

The standalone validation assets identify their deterministic source archive and SHA-256,
baseline/input-file manifest, exact Qt patch, execution/broker image identities,
distro/architecture, compiler, Qt/TLS configuration, complete installed package
versions, test counts, elapsed/cycle/traffic/counter summaries and final buffers.
These results describe the tested source snapshot and are distinct from CI
results for the merged commit and annotated `v1.0.1` tag. Release assets record
the corresponding commit, tag and CI run identities without self-referential
identifiers in this document.

At the time of this validation, Qt 6.5.3 checks remained configured in CI; this
record does not claim a fresh local run on that target. The legacy Qt 5 TLS test
runtime is described in [RELEASE.md](RELEASE.md). Other architectures,
Windows/macOS, deployment images and additional broker versions are not
certified by these amd64 checks.
Opt-in reconnect jitter/backoff and correlated asynchronous per-publish outcomes
remain deferred; existing publish admission/aggregate-confirm and
application-owned recovery policies are unchanged.

## 1.0.0 Validation Record (Historical)

Release preparation was checked on 2026-11-04 after prerequisite PRs #54-#61.
The final exact commit is recorded by the annotated release tag and published
validation asset, avoiding a self-referential commit identifier in this file.

### Local Baseline Evidence

- Debian 11 container, Qt 5.15.2, GCC 10.2.1, C++11.
- RabbitMQ 3.13 with freshly generated, verified localhost TLS certificates.
- Full suite: parser 102, flow 37, client 61, exchange 27, queue 60, channel 6:
  **293 checks passed, zero failures**.
- Git-free shared/static CMake installation and external consumers passed.
- Git-free qmake in-source regeneration/rebuild, installation and external
  consumer passed; version 1.0.0 and SONAME `libqamqp.so.1` verified.
- Required license/provenance/migration documents verified in both install trees.
- Source nested inside an unrelated parent repository retained release metadata.
- ASan/UBSan parser and flow suites passed with leak detection enabled. An
  allocated thread-local depth counter initially leaked four bytes; it was
  replaced by a C++11 `thread_local` value and the gate was rerun successfully.
- Reconnect soak: 100 cycles, six exchange/queue pairs, 12 stable channel numbers,
  1800 messages of at least 8192 payload bytes, 20501 ms measured loop time.
  Final buffered bytes: 0. Object counts and payload/control/writer accounting
  returned to their expected baseline on every cycle.

### Publication Evidence

CI uploads package, sanitizer and broker/soak logs. Both Qt matrix entries must
pass on the merged commit and on `v1.0.0`. Source archives and logs are published
with SHA-256 checksums. A successful old PR run is not substituted for those gates.

The inherited root `LICENSE` Git blob remains
`fe891b45db3971d4f9956d83afc78c4410b229ca`. The additional LGPL 2.1 text is copied
from GNU, not rewritten. Existing source grants and original authors are retained;
see `LICENSING.md` for the unresolved inherited version discrepancy.

These results establish the documented build and regression baselines. They are
not a blanket guarantee of every platform, broker, allocator RSS pattern, or
downstream deployment's distribution compliance.
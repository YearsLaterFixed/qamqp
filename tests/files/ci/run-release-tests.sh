#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Copyright (C) 2026 Fabian Suhr (YearsLaterFixed)
set -Eeuo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
work=$(realpath -m "${1:?Specify an empty scratch output directory outside the source tree}")
case "$work/" in
  "$root/"*) echo 'Output directory must be outside the source tree' >&2; exit 1 ;;
esac
mkdir -p "$work"
test -z "$(ls -A "$work")"
evidence="$work/evidence"
mkdir "$evidence"
trap 'echo "Release validation failed at line $LINENO; see $evidence" >&2' ERR

: "${QAMQP_EXPECT_QT:?Set the exact expected Qt patch version}"
: "${QAMQP_EXPECT_VERSION:?Set the independently expected release version}"
: "${QAMQP_BROKER_CONTAINER:?Set the disposable test broker container name}"
: "${QAMQP_BROKER_IMAGE:?Set the pinned broker image reference}"
: "${QAMQP_EXECUTION_IMAGE:?Set the execution image identity}"

source_commit=$(git -c safe.directory="$root" -C "$root" rev-parse HEAD)
version=$(git -c safe.directory="$root" -C "$root" show HEAD:qamqp.pri \
  | sed -n 's/\r$//; s/^QAMQP_VERSION = //p')
if [ "$version" != "$QAMQP_EXPECT_VERSION" ]; then
  echo "Source version $version does not match expected $QAMQP_EXPECT_VERSION" >&2
  exit 1
fi
case "${GITHUB_REF:-}" in
  refs/tags/*)
    test "$GITHUB_REF" = "refs/tags/v$QAMQP_EXPECT_VERSION"
    test "$(git -c safe.directory="$root" -C "$root" cat-file -t "$GITHUB_REF")" = tag
    test "$(git -c safe.directory="$root" -C "$root" rev-parse "$GITHUB_REF^{commit}")" = "$source_commit"
    ;;
esac
{
  echo "Release version: $QAMQP_EXPECT_VERSION"
  echo "Source commit: $source_commit"
  echo "Ref: ${GITHUB_REF:-local-HEAD}"
  echo "Run ID: ${GITHUB_RUN_ID:-not-a-CI-run}"
  echo "Run attempt: ${GITHUB_RUN_ATTEMPT:-not-a-CI-run}"
  if [ -n "${GITHUB_RUN_ID:-}" ]; then
    echo "Run URL: ${GITHUB_SERVER_URL:?}/${GITHUB_REPOSITORY:?}/actions/runs/$GITHUB_RUN_ID"
  fi
} > "$evidence/release-identity.txt"

{
  echo "Source commit: $source_commit"
  echo "Execution image: $QAMQP_EXECUTION_IMAGE"
  echo "Broker image: $QAMQP_BROKER_IMAGE"
  echo "Qt source SHA-256: ${QAMQP_QT_SOURCE_SHA256:-provided-by-install-qt-action}"
  cat /etc/os-release
  cat /etc/debian_version
  uname -m
  dpkg --print-architecture
  c++ --version
  cmake --version
  qmake -v
  echo "qmake -query QT_VERSION: $(qmake -query QT_VERSION)"
  openssl version -a
  docker inspect --format 'Broker image ID: {{.Image}}' "$QAMQP_BROKER_CONTAINER"
  docker exec --user rabbitmq "$QAMQP_BROKER_CONTAINER" rabbitmq-diagnostics -q server_version
} > "$evidence/environment.txt" 2>&1
dpkg-query -W -f='${binary:Package}\t${Version}\t${Architecture}\n' \
  > "$evidence/installed-packages.txt"
docker image inspect "$QAMQP_BROKER_IMAGE" > "$evidence/broker-image.json"
if [ -f /opt/qt/ci-config.summary ]; then
  cp /opt/qt/ci-config.summary "$evidence/qt-config.summary"
fi

test "$(qmake -query QT_VERSION)" = "$QAMQP_EXPECT_QT"
if [ -n "${QAMQP_EXPECT_DEBIAN:-}" ]; then
  # shellcheck source=/dev/null
  . /etc/os-release
  test "$ID" = debian
  test "$VERSION_CODENAME" = trixie
  test "$(cat /etc/debian_version)" = "$QAMQP_EXPECT_DEBIAN"
  test "$(dpkg --print-architecture)" = amd64
fi

git -c safe.directory="$root" -C "$root" archive --format=tar --prefix="qamqp-$version/" \
  HEAD -- . ':!logs' ':!*.bak' ':!*.orig' ':!*.rej' | gzip -n > "$evidence/qamqp-$version.tar.gz"
git -c safe.directory="$root" -C "$root" archive --format=tar --prefix="qamqp-$version/" \
  HEAD -- . ':!logs' ':!*.bak' ':!*.orig' ':!*.rej' | gzip -n > "$work/repeated-archive.tar.gz"
cmp "$evidence/qamqp-$version.tar.gz" "$work/repeated-archive.tar.gz"
rm "$work/repeated-archive.tar.gz"
(cd "$evidence" && sha256sum "qamqp-$version.tar.gz" > source-SHA256SUMS)
mkdir "$work/extracted"
tar -xzf "$evidence/qamqp-$version.tar.gz" -C "$work/extracted"
source_dir="$work/extracted/qamqp-$version"

cat > "$work/qt-environment.cpp" <<'CPP'
#include <QCoreApplication>
#include <QLibraryInfo>
#include <QSslSocket>
#include <iostream>
int main(int argc, char **argv)
{
    QCoreApplication app(argc, argv);
    std::cout << "Runtime Qt: " << qVersion() << "\nC++ mode: " << __cplusplus
              << "\nQt debug build: " << QLibraryInfo::isDebugBuild()
#ifdef QT_SHARED
              << "\nQt linkage: shared"
#else
              << "\nQt linkage: static"
#endif
#if QT_VERSION >= QT_VERSION_CHECK(6, 1, 0)
              << "\nTLS backend: " << QSslSocket::activeBackend().toStdString()
#endif
              << "\nTLS build: " << QSslSocket::sslLibraryBuildVersionString().toStdString()
              << "\nTLS runtime: " << QSslSocket::sslLibraryVersionString().toStdString()
              << std::endl;
    return !QSslSocket::supportsSsl() || argc != 2 || QString::fromLatin1(qVersion()) != argv[1];
}
CPP
cat > "$work/qt-environment.pro" <<'QMAKE'
QT = core network
CONFIG += console
CONFIG -= app_bundle
equals(QT_MAJOR_VERSION, 5): CONFIG += c++11
TEMPLATE = app
TARGET = qt-environment
SOURCES = qt-environment.cpp
QMAKE
(
  cd "$work"
  qmake qt-environment.pro
  make -j2
  ./qt-environment "$QAMQP_EXPECT_QT"
) > "$evidence/qt-runtime.txt" 2>&1

validate_results() {
  python3 - "$1" "$2" <<'PY'
import sys
import xml.etree.ElementTree as ET

with open(sys.argv[1], encoding="utf-8") as functions:
    expected = {line.strip().removesuffix("()") for line in functions if line.strip()}
if not expected:
    sys.exit("No discoverable test functions")
results = ET.parse(sys.argv[2]).getroot()
observed = {
    test.attrib["name"] for test in results.findall("TestFunction")
    if test.find("Incident[@type='pass']") is not None
}
if expected - observed:
    sys.exit("Missing test results: " + ", ".join(sorted(expected - observed)))
for incident in results.iter("Incident"):
    if incident.get("type") != "pass":
        sys.exit("Unexpected QtTest incident: " + ET.tostring(incident, encoding="unicode"))
for message in results.iter("Message"):
    if message.get("type") in {"skip", "fail", "fatal", "xfail", "xpass"}:
        sys.exit("Unexpected QtTest message: " + ET.tostring(message, encoding="unicode"))
if not list(results.iter("Incident")):
    sys.exit("No test incidents recorded")
seen = set()
for test in results.findall("TestFunction"):
    for incident in test.findall("Incident"):
        key = (test.attrib["name"], incident.findtext("DataTag", default=""))
        if key in seen:
            sys.exit("Duplicate test/data row: " + repr(key))
        seen.add(key)
PY
}

mkdir "$work/src"
(cd "$work/src" && qmake "$source_dir/src/src.pro" && make -j2) \
  > "$evidence/library-build.txt" 2>&1
qt_library_path="$(qmake -query QT_INSTALL_LIBS)${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LD_LIBRARY_PATH="$work/src${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

for suite in qamqpparser qamqpflow qamqpclient qamqpchannel qamqpqueue qamqpexchange; do
  build="$work/tests/auto/$suite"
  mkdir -p "$build"
  (cd "$build" && qmake "$source_dir/tests/auto/$suite/$suite.pro" && make -j2) \
    > "$evidence/$suite-build.txt" 2>&1
  "$build/tst_$suite" -functions > "$evidence/$suite-functions.txt"
  case "$suite" in
    qamqpclient)
      required='autoReconnect autoReconnectTimeout sslConnect sslRejectsUntrustedCertificate sslRejectsWrongPeerName multiChannelReconnectSoak multiStreamBrokerRestart' ;;
    qamqpflow)
      required='silentPeerExpiresNegotiatedHeartbeat heartbeatTimeoutReconnectsOnce sustainedPublishPressure writeQueueDiscardOnDisconnect sixStreamControlledRecovery' ;;
    qamqpqueue) required='receiveOverflowRecovery publishAdmissionIsNotBrokerConfirmation multiQueueOverflowIsolation' ;;
    *) required='' ;;
  esac
  for function in $required; do
    grep -Fx "$function()" "$evidence/$suite-functions.txt"
  done
  (
    cd "$build"
    timeout 25m "./tst_$suite" -o "$evidence/$suite.xml",xml -o "$evidence/$suite.txt",txt
  )
  validate_results "$evidence/$suite-functions.txt" "$evidence/$suite.xml"
  cat "$evidence/$suite.txt"
done

printf 'multiChannelReconnectSoak()\n' > "$evidence/soak-functions.txt"
(
  cd "$work/tests/auto/qamqpclient"
  QAMQP_SOAK_CYCLES=100 timeout 10m ./tst_qamqpclient multiChannelReconnectSoak \
    -o "$evidence/reconnect-soak.xml",xml -o "$evidence/reconnect-soak.txt",txt
)
validate_results "$evidence/soak-functions.txt" "$evidence/reconnect-soak.xml"
cat "$evidence/reconnect-soak.txt"

python3 - "$evidence" <<'PY'
import pathlib
import re
import sys

evidence = pathlib.Path(sys.argv[1])
scenarios = [
    ("qamqpclient", "Broker failure recovery PASS:", "broker-failure-summary.txt", 2, 3),
    ("qamqpqueue", "Six-queue overflow isolation PASS:", "overflow-isolation-summary.txt", 6, None),
    ("qamqpflow", "Controlled six-stream recovery PASS:", "controlled-recovery-summary.txt", 2, 3),
]
for suite, marker, filename, count, cycles in scenarios:
    lines = [line for line in (evidence / (suite + ".txt")).read_text().splitlines() if marker in line]
    if len(lines) != count:
        sys.exit("Missing resilience scenario rows: " + marker)
    for line in lines:
        fields = dict(re.findall(r"([a-z][a-z-]*) (\d+)", line.split(marker, 1)[1]))
        if fields.get("streams") != "6" or fields.get("final-buffered-bytes") != "0":
            sys.exit("Invalid stream/buffer summary: " + line)
        if cycles is not None and int(fields.get("cycles", "0")) < cycles:
            sys.exit("Insufficient failure cycles: " + line)
        for field in ("deliveries", "payload-bytes", "elapsed-ms", "ticks"):
            if int(fields.get(field, "0")) <= 0:
                sys.exit("Missing traffic/progress metric: " + line)
    (evidence / filename).write_text("\n".join(lines) + "\n")
PY

export LD_LIBRARY_PATH="$qt_library_path"
bash "$source_dir/tests/files/ci/check-release.sh" \
  "$work/packages" 2>&1 | tee "$evidence/package-validation.txt"

if [ "${QAMQP_RUN_SANITIZERS:-0}" = 1 ]; then
  bash "$source_dir/tests/files/ci/run-sanitizers.sh" "$work/sanitizers" \
    2>&1 | tee "$evidence/sanitizers.txt"
  if grep -E '^(SKIP|XFAIL|XPASS)|[1-9][0-9]* skipped' "$evidence/sanitizers.txt"; then
    echo 'Unexpected skipped or expected-failure sanitizer test' >&2
    exit 1
  fi
fi
echo 'Full release validation: PASS'

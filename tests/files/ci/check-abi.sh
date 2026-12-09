#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Copyright (C) 2026 Fabian Suhr (YearsLaterFixed)
set -Eeuo pipefail

work=$(realpath -m "${1:?Specify an empty ABI output directory}")
release=$(realpath "${2:?Specify the installed release prefix}")
expected=${QAMQP_EXPECT_VERSION:?Supply the independently expected release version}
baseline_commit=87f8868992f2137cb9112266530b3efb1d7a526c
baseline_sha256=4bb30ca024cff6b631fe6eb6e6bc946f4d902ab8061a1f4ffe04db76bf5d634e
case "$work/" in
  "$release/"*) echo 'ABI output must be outside the installed release' >&2; exit 1 ;;
esac
mkdir -p "$work"
if [ -n "$(ls -A "$work")" ]; then
  echo "ABI output directory must be empty: $work" >&2; exit 1
fi
trap 'echo "ABI validation failed at line $LINENO; see $work" >&2' ERR
abidiff --version
save_reports() {
  mkdir -p "$work/evidence"
  for file in environment.txt public-headers.diff public-api.suppr baseline-symbols.txt release-symbols.txt \
      abidiff.txt old-consumer.sha256 baseline-loaded-libraries.txt release-loaded-libraries.txt \
      baseline-layout.txt release-layout.txt; do
    if [ -f "$work/$file" ]; then cp "$work/$file" "$work/evidence/"; fi
  done
}
trap save_reports EXIT
qt_library_path="$(qmake -query QT_INSTALL_LIBS)${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
unset LD_PRELOAD
archive="$work/baseline.tar.gz"
if [ -n "${QAMQP_ABI_BASELINE_ARCHIVE:-}" ]; then
  cp "$QAMQP_ABI_BASELINE_ARCHIVE" "$archive"
else
  curl --fail --location --retry 3 \
    "https://codeload.github.com/YearsLaterFixed/qamqp/tar.gz/$baseline_commit" -o "$archive"
fi
echo "$baseline_sha256  $archive" | sha256sum --check --strict
mkdir "$work/baseline-source"
tar -xzf "$archive" -C "$work/baseline-source" --strip-components=1
test ! -e "$work/baseline-source/.git"
baseline="$work/baseline-install"
{
  echo "Baseline commit: $baseline_commit"
  echo "Baseline archive SHA-256: $baseline_sha256"
  echo "Release under test: $expected"
  qmake -v
  c++ --version
  abidiff --version
} > "$work/environment.txt" 2>&1
cmake -S "$work/baseline-source" -B "$work/baseline-build" \
  -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_INSTALL_LIBDIR=lib -DCMAKE_INSTALL_PREFIX="$baseline"
cmake --build "$work/baseline-build" -j2
cmake --install "$work/baseline-build"
old_library="$baseline/lib/libqamqp.so.1.0.0"
new_library="$release/lib/libqamqp.so.$expected"
for library in "$old_library" "$new_library"; do
  test -s "$library"
  readelf -d "$library" | grep -F 'Library soname: [libqamqp.so.1]'
  readelf -S "$library" | grep -F '.debug_info'
done
diff -ru "$baseline/include" "$release/include" > "$work/public-headers.diff" || {
  status=$?
  test "$status" = 1
}
nm -D --defined-only --demangle "$old_library" > "$work/baseline-symbols.txt"
nm -D --defined-only --demangle "$new_library" > "$work/release-symbols.txt"
for symbol in 'QAmqpQueue::discardedMessageCount() const' \
    'QAmqpQueue::discardedMessageCount(QAmqpQueue::OverflowReason) const' \
    'QAmqpClient::isReconnectScheduled() const' 'QAmqpClient::scheduledReconnectDelay() const' \
    'QAmqpClient::reconnectAttempt() const' 'QAmqpClient::reconnectAttemptCount() const' \
    'QAmqpClient::writeQueueOverflowCount() const' 'QAmqpClient::writeQueueDiscardCount() const' \
    'QAmqpClient::discardedWriteBytes() const' 'QAmqpClient::reconnectScheduled(' \
    'QAmqpClient::reconnectAttemptStarted('; do
  grep -F "$symbol" "$work/release-symbols.txt"
done
cat > "$work/public-api.suppr" <<'SUPPRESS'
[suppress_function]
  symbol_name_not_regexp = QAmqp|QAMQP
# Compiler-emitted QList methods for private deferred publishes are not public ABI.
[suppress_function]
  name_regexp = ^QList<QAmqpExchangePrivate::PendingPublish>::
# Qt's internal hash-storage helpers are not QAMQP API either.
[suppress_function]
  name_regexp = ^QHashPrivate::
[suppress_variable]
  symbol_name_not_regexp = QAmqp|QAMQP
SUPPRESS
abidiff --no-added-syms --drop-private-types --no-default-suppression \
  --suppressions "$work/public-api.suppr" \
  --headers-dir1 "$baseline/include/qamqp" --headers-dir2 "$release/include/qamqp" \
  "$old_library" "$new_library" > "$work/abidiff.txt" 2>&1 || {
    status=$?
    cat "$work/abidiff.txt"
    exit "$status"
  }

mkdir "$work/old-consumer-source"
cat > "$work/old-consumer-source/main.cpp" <<'CPP'
#include <qamqpclient.h>
#include <qamqpauthenticator.h>
#include <qamqpexchange.h>
#include <qamqpqueue.h>
#include <QCoreApplication>
#include <iostream>
int main(int argc, char **argv)
{
    QCoreApplication app(argc, argv);
    if (argc != 2 || QString::fromLatin1(QAMQP_VERSION) != QLatin1String("1.0.0") ||
        QAmqpClient::gitVersion() != QString::fromLatin1(argv[1]))
        return 1;
    QAmqpClient client;
    client.setHost("127.0.0.1");
    client.setMaxWriteQueueBytes(4096);
    QAmqpQueue *queue = client.createQueue("old-consumer");
    QAmqpExchange *exchange = client.createExchange("old-consumer");
    if (!queue || !exchange || client.isConnected() || queue->channelNumber() != 1 ||
        exchange->channelNumber() != 2 || queue->name() != QLatin1String("old-consumer") ||
        !queue->isEmpty() || client.maxWriteQueueBytes() != 4096)
        return 1;
    QAmqpPlainAuthenticator auth("synthetic", "synthetic");
    QAmqpAuthenticator *interface = &auth;
    if (interface->type() != QLatin1String("AMQPLAIN"))
        return 1;
    QAmqpMessage message;
    message.setHeader("synthetic", 42);
    const QAmqpMessage copy(message);
    if (copy.header("synthetic").toInt() != 42 || !(copy == message))
        return 1;
    const auto connection = QObject::connect(&client, &QAmqpClient::connected, &app, [] {});
    if (!connection)
        return 1;
    std::cout << "Unchanged old-API consumer PASS: runtime " << argv[1] << " Qt " << qVersion() << '\n';
    return 0;
}
CPP
cat > "$work/old-consumer-source/CMakeLists.txt" <<'CMAKE'
cmake_minimum_required(VERSION 3.14)
project(QAMQPOldConsumer LANGUAGES CXX)
find_package(QAMQP 1.0.0 EXACT CONFIG REQUIRED)
add_executable(old-consumer main.cpp)
target_link_libraries(old-consumer PRIVATE QAMQP::qamqp)
CMAKE
cat > "$work/old-consumer-source/layout.cpp" <<'CPP'
#include <qamqpclient.h>
#include <qamqpauthenticator.h>
#include <qamqpexchange.h>
#include <qamqpqueue.h>
#include <iostream>
template<class T> void layout(const char *name)
{ std::cout << name << ' ' << sizeof(T) << ' ' << alignof(T) << '\n'; }
int main()
{
#define LAYOUT(T) layout<T>(#T)
    LAYOUT(QAmqpAuthenticator); LAYOUT(QAmqpPlainAuthenticator); LAYOUT(QAmqpChannel);
    LAYOUT(QAmqpClient); LAYOUT(QAmqpExchange); LAYOUT(QAmqpQueue);
    LAYOUT(QAmqpMessage); LAYOUT(QAmqpTable); LAYOUT(QAMQP::Decimal);
}
CPP
cat >> "$work/old-consumer-source/CMakeLists.txt" <<'CMAKE'
add_executable(layout layout.cpp)
target_link_libraries(layout PRIVATE QAMQP::qamqp)
CMAKE
cmake -S "$work/old-consumer-source" -B "$work/old-consumer-build" \
  -DQAMQP_DIR="$baseline/lib/cmake/QAMQP" -DCMAKE_PREFIX_PATH="${CMAKE_PREFIX_PATH:-}"
cmake --build "$work/old-consumer-build" -j2
binary="$work/old-consumer-build/old-consumer"
sha256sum "$binary" > "$work/old-consumer.sha256"
for prefix in "$baseline" "$release"; do
  label=release
  runtime=$expected
  if [ "$prefix" = "$baseline" ]; then label=baseline; runtime=1.0.0; fi
  LD_LIBRARY_PATH="$prefix/lib${qt_library_path:+:$qt_library_path}" LD_TRACE_LOADED_OBJECTS=1 \
    "$binary" > "$work/$label-loaded-libraries.txt"
  loaded=$(awk '$1 == "libqamqp.so.1" && $2 == "=>" {print $3}' "$work/$label-loaded-libraries.txt")
  test -n "$loaded"
  test "$(realpath "$loaded")" = "$(realpath "$prefix/lib/libqamqp.so.$runtime")"
  LD_LIBRARY_PATH="$prefix/lib${qt_library_path:+:$qt_library_path}" LD_BIND_NOW=1 "$binary" "$runtime"
done
sha256sum --check --strict "$work/old-consumer.sha256"
LD_LIBRARY_PATH="$baseline/lib${qt_library_path:+:$qt_library_path}" \
  "$work/old-consumer-build/layout" > "$work/baseline-layout.txt"
mkdir "$work/layout-source"
cp "$work/old-consumer-source/layout.cpp" "$work/layout-source/"
cat > "$work/layout-source/CMakeLists.txt" <<'CMAKE'
cmake_minimum_required(VERSION 3.14)
project(QAMQPLayout LANGUAGES CXX)
find_package(QAMQP CONFIG REQUIRED)
add_executable(layout layout.cpp)
target_link_libraries(layout PRIVATE QAMQP::qamqp)
CMAKE
cmake -S "$work/layout-source" -B "$work/release-layout-build" \
  -DQAMQP_DIR="$release/lib/cmake/QAMQP" -DCMAKE_PREFIX_PATH="${CMAKE_PREFIX_PATH:-}"
cmake --build "$work/release-layout-build" -j2
LD_LIBRARY_PATH="$release/lib${qt_library_path:+:$qt_library_path}" \
  "$work/release-layout-build/layout" > "$work/release-layout.txt"
cmp "$work/baseline-layout.txt" "$work/release-layout.txt"
echo 'Same-toolchain public ABI/layout, SONAME 1 and unchanged old-API binary: PASS'

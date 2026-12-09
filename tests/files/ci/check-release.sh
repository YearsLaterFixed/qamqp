#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Copyright (C) 2026 Fabian Suhr (YearsLaterFixed)
set -Eeuo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
work=$(realpath -m "${1:?Specify an empty scratch output directory outside the source tree}")
expected=${QAMQP_EXPECT_VERSION:?Supply the independently expected release version}
if ! [[ "$expected" =~ ^1\.[0-9]+\.[0-9]+$ ]]; then
  echo "Expected a 1.x.y release version, received: $expected" >&2; exit 1
fi
case "$work/" in
  "$root/"*) echo 'Output directory must be outside the source tree' >&2; exit 1 ;;
esac
mkdir -p "$work"
if [ -n "$(ls -A "$work")" ]; then
  echo "Output directory must be empty: $work" >&2; exit 1
fi
trap 'echo "Package validation failed at line $LINENO; see $work" >&2' ERR
source_dir="$work/source"
mkdir "$source_dir"
tar -C "$root" --exclude='./.git' --exclude='./logs' --exclude='*.bak' \
  --exclude='*.orig' --exclude='*.rej' -cf - . | tar -xf - -C "$source_dir"
test ! -e "$source_dir/.git"
test "$(sed 's/\r$//' "$source_dir/qamqp.pri" | sed -n 's/^QAMQP_VERSION = //p')" = "$expected"
test "$(sed -n 's/\r$//; s/^#define QAMQP_VERSION "\(.*\)"/\1/p' "$source_dir/src/qamqpglobal.h")" = "$expected"
echo "Package validation: ${GITHUB_SHA:-local-source-copy}; expected release $expected"
cmake --version | head -n 1
c++ --version | head -n 1
qmake -v
qt_library_path="$(qmake -query QT_INSTALL_LIBS)${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
unset LD_PRELOAD

check_install() {
  local prefix=$1
  for file in LICENSE COPYING.LESSER LICENSING.md README.md CHANGELOG.md \
      LICENSES/MIT-historical.txt docs/RELEASE.md docs/VALIDATION.md; do
    cmp "$source_dir/$file" "$prefix/share/doc/QAMQP/$file"
  done
  for header in "$source_dir"/src/*.h; do
    case "$header" in
      *_p.h) continue ;;
    esac
    if [ -f "$prefix/include/qamqp/$(basename "$header")" ]; then
      cmp "$header" "$prefix/include/qamqp/$(basename "$header")"
    fi
  done
  for header in qamqpauthenticator qamqpchannel qamqpclient qamqpexchange qamqpglobal qamqpmessage qamqpqueue qamqptable; do
    test -s "$prefix/include/qamqp/$header.h"
  done
  test -z "$(find "$prefix/include" -name '*_p.h' -print)"
}

check_loaded() {
  local binary=$1 prefix=$2 log=$3 loaded
  LD_LIBRARY_PATH="$prefix/lib${qt_library_path:+:$qt_library_path}" \
    LD_TRACE_LOADED_OBJECTS=1 "$binary" > "$log"
  loaded=$(awk '$1 == "libqamqp.so.1" && $2 == "=>" {print $3}' "$log")
  test -n "$loaded"
  test "$(realpath "$loaded")" = "$(realpath "$prefix/lib/libqamqp.so.$expected")"
  LD_LIBRARY_PATH="$prefix/lib${qt_library_path:+:$qt_library_path}" LD_BIND_NOW=1 "$binary" "$expected"
}

mkdir "$work/consumer-source"
cp "$source_dir/tests/cmake-consumer/"* "$work/consumer-source/"
for shared in ON OFF; do
  build="$work/cmake-$shared"
  prefix="$work/install-$shared"
  cmake -S "$source_dir" -B "$build" -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DBUILD_SHARED_LIBS="$shared" -DCMAKE_INSTALL_LIBDIR=lib -DCMAKE_INSTALL_PREFIX="$prefix"
  cmake --build "$build" -j2
  cmake --install "$build"
  check_install "$prefix"
  if [ "$shared" = ON ]; then
    readelf -d "$prefix/lib/libqamqp.so.$expected" | grep -F 'Library soname: [libqamqp.so.1]'
  fi
  mv "$source_dir" "$work/hidden-source"
  mv "$build" "$work/hidden-build"
  cmake -S "$work/consumer-source" -B "$work/consumer-$shared" \
    -DQAMQP_EXPECT_VERSION="$expected" -DQAMQP_DIR="$prefix/lib/cmake/QAMQP" \
    -DCMAKE_PREFIX_PATH="${CMAKE_PREFIX_PATH:-}"
  cmake --build "$work/consumer-$shared" --verbose -j2
  if [ "$shared" = ON ]; then
    check_loaded "$work/consumer-$shared/qamqp-consumer" "$prefix" "$work/consumer-$shared/loaded-libraries.txt"
  else
    LD_LIBRARY_PATH="$qt_library_path" LD_TRACE_LOADED_OBJECTS=1 \
      "$work/consumer-$shared/qamqp-consumer" > "$work/consumer-$shared/loaded-libraries.txt"
    if grep -F 'libqamqp.so' "$work/consumer-$shared/loaded-libraries.txt"; then
      echo 'Static consumer unexpectedly loads shared QAMQP' >&2; exit 1
    fi
    LD_LIBRARY_PATH="$qt_library_path" "$work/consumer-$shared/qamqp-consumer" "$expected"
  fi
  mv "$work/hidden-build" "$build"
  mv "$work/hidden-source" "$source_dir"
done
mkdir "$work/qmake-build"
(
  cd "$work/qmake-build"
  qmake "$source_dir/src/src.pro" "PREFIX=$work/qmake-install"
  make -j2
  qmake "$source_dir/src/src.pro" "PREFIX=$work/qmake-install"
  make -j2
  make install
)
check_install "$work/qmake-install"
readelf -d "$work/qmake-install/lib/libqamqp.so.$expected" | grep -F 'Library soname: [libqamqp.so.1]'
mv "$source_dir" "$work/hidden-source"
mv "$work/qmake-build" "$work/hidden-build"
mkdir "$work/qmake-consumer"
(
  cd "$work/qmake-consumer"
  qmake "$work/consumer-source/qmake-consumer.pro" "QAMQP_PREFIX=$work/qmake-install"
  make -j2
)
check_loaded "$work/qmake-consumer/qamqp-qmake-consumer" "$work/qmake-install" \
  "$work/qmake-consumer/loaded-libraries.txt"
mv "$work/hidden-build" "$work/qmake-build"
mv "$work/hidden-source" "$source_dir"
bash "$source_dir/tests/files/ci/check-abi.sh" "$work/abi" "$work/install-ON"
echo 'Git-free additive-API consumers, shared/static isolation, qmake regeneration, ABI, SONAME and notices: PASS'

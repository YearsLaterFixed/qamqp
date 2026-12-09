#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Copyright (C) 2026 Fabian Suhr (YearsLaterFixed)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
work=${1:?Specify a scratch output directory outside the source tree}
: "${QAMQP_EXPECT_QT:?Set the exact expected Qt patch version}"
actual_qt=$(qmake -query QT_VERSION)
if [ "$actual_qt" != "$QAMQP_EXPECT_QT" ]; then
  echo "Sanitizer Qt version $actual_qt does not match expected $QAMQP_EXPECT_QT" >&2
  exit 1
fi
echo "Sanitizer qmake -query QT_VERSION: $actual_qt"
mkdir -p "$work"
flags='-fsanitize=address,undefined -fno-omit-frame-pointer -g'
cmake -S "$root" -B "$work/library" -DBUILD_SHARED_LIBS=ON \
  -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS="$flags" \
  -DCMAKE_SHARED_LINKER_FLAGS=-fsanitize=address,undefined
cmake --build "$work/library" -j2
export ASAN_OPTIONS=detect_leaks=1:halt_on_error=1
export UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1
export LD_LIBRARY_PATH="$work/library${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
for suite in qamqpparser qamqpflow qamqpclient; do
  mkdir -p "$work/$suite"
  (
    cd "$work/$suite"
    qmake "$root/tests/auto/$suite/$suite.pro" "LIBS+=-L$work/library" \
      "QMAKE_CXXFLAGS+=$flags" "QMAKE_LFLAGS+=-fsanitize=address,undefined"
    make -j2
    if [ "$suite" = qamqpclient ]; then
      ./tst_qamqpclient authenticatorOwnership authenticatorNullInput \
        missingAuthenticatorFailsHandshake authenticatorWriteCallback
    else
      "./tst_$suite"
    fi
  )
done
echo 'AddressSanitizer/UndefinedBehaviorSanitizer parser, flow and authenticator gates: PASS'
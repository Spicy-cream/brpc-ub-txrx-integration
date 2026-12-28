#!/usr/bin/env bash
# Usage: bash verify.sh V1_ROOT V2_ROOT NEW_OUTPUT_DIRECTORY
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
v1=$(realpath "$1")
v2=$(realpath "$2")
out=$(realpath -m "$3")
if [[ -e $out ]]; then echo "Output must be new: $out" >&2; exit 2; fi
src=$out/stage/src/ubsocket
build=$out/build
python3 -B "$here/stage.py" "$v2" "$out/stage"
extra=()
if grep -q TransToPosixErrno "$src/csrc/common/ubsocket_errno.h"; then
    extra+=(-DUTE_HAS_POSIX_CODES)
fi
cmake -S "$src" -B "$build" -DBUILD_URMA_DLOPEN_BACKEND=ON -DCMAKE_BUILD_TYPE=Release
cmake --build "$build" --target ubsocket_static ubsocket_shared -j "${JOBS:-4}"
"${CXX:-g++}" -std=c++17 -O2 -DENABLE_CPU_MONOTONIC -DURMA_BACKEND_ENABLED \
    -DURMA_DLOPEN_BACKEND_ENABLED -I"$src" -I"$src/csrc" -I"$src/csrc/core/urma" \
    -I"$src/csrc/core/urma/tx_rx" -I"$build/csrc/common" \
    "${extra[@]}" "$here/smoke.cpp" "$build/csrc/libubsocket.a" -ldl -pthread -o "$out/smoke"
"$out/smoke"
python3 -B "$here/compare.py" "$v1" "$v2" | tee "$out/comparison.log"
python3 -B "$here/compare.py" "$v1" "$v2" --sanitize
cmake -S "$here/.." -B "$out/standalone" -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror"
cmake --build "$out/standalone" -j "${JOBS:-4}"
ctest --test-dir "$out/standalone" --output-on-failure

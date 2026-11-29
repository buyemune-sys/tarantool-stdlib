#!/bin/sh
# Run a benchmark with the JIT on and off, in separate processes
# (CONVENTIONS.md, B2). Usage: tools/bench.sh bench/<name>.lua
#
# The Tarantool is the project's, pinned in app.manifest.lock (B1). For
# results that go to bench/results/, record the Docker image digest and the
# hardware alongside the output (B5).
set -eu

if [ $# -ne 1 ]; then
    echo "usage: tools/bench.sh bench/<name>.lua" >&2
    exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd)
tt=${TT:-tt}
cd "$root"
"$tt" package build >/dev/null

for mode in on off; do
    STD_BENCH_JIT=$mode LUA_PATH="$root/bench/?.lua;;" \
        "$tt" run -e "if os.getenv('STD_BENCH_JIT') == 'off' then jit.off() end" "$1"
done

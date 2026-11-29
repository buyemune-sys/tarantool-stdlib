#!/bin/sh
# Run the Lua tests with tt test. luatest writes its servers and logs to
# _build/var rather than /tmp (CONVENTIONS.md, T8). Arguments go to tt test.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
export VARDIR="${VARDIR:-$root/_build/var}"
cd "$root"
exec "${TT:-tt}" test "$@"

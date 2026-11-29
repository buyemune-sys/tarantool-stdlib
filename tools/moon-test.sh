#!/bin/sh
# Compile the MoonScript tests to Lua and run them with tt test
# (CONVENTIONS.md, T6). moonc is go-moonscript at a pinned commit; it has
# no release tags yet. Arguments go to tt test.
set -eu

MOONC_MODULE=github.com/tarantool-contrib/go-moonscript/cmd/moonc
MOONC_VERSION=e27b41872bcf06c62a33a76cfa00b46f60b2f374

root=$(cd "$(dirname "$0")/.." && pwd)
# luatest writes its servers and logs here, not to /tmp (CONVENTIONS.md, T8).
export VARDIR="${VARDIR:-$root/_build/var}"
bin="$root/_build/tools/bin"
moonc="$bin/moonc-$MOONC_VERSION"
out="$root/_build/moon-test"

if [ ! -x "$moonc" ]; then
    mkdir -p "$bin"
    GOBIN="$bin" go install "$MOONC_MODULE@$MOONC_VERSION"
    mv "$bin/moonc" "$moonc"
fi

rm -rf "$out"
mkdir -p "$out"
for src in "$root"/test/moon/*_test.moon; do
    name=$(basename "$src" .moon)
    "$moonc" --correlate -o "$out/$name.lua" "$src"
done

cd "$root"
exec "${TT:-tt}" test _build/moon-test "$@"

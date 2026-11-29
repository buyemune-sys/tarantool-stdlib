# tarantool-stdlib

An alternative standard library for Tarantool 3.x, usable from both Lua and
MoonScript. It lives alongside the built-in modules and does not patch them.

The public API is Lua. Internals may use LuaJIT FFI or native modules in C,
Rust or Zig, built with tt v3: Lua by default, C where a benchmark proves the
speed-up, Rust where memory safety matters more than usual, Zig last. The
package has no runtime rock dependencies; external native libraries are C
first, then Rust.

Status: design. There is no code yet; the rules every module will follow are in
[CONVENTIONS.md](CONVENTIONS.md) (in Russian).

## Development

The project is a tt v3 package (`app.manifest.toml`). The Tarantool it runs
on is pinned in `app.manifest.lock`; `tt binary install tarantool 3.9.0`
installs it into the project. Writing the pin needs a tt v3 newer than
3.0.0-alpha.2 (built from the v3 branch).

```sh
tools/test.sh                            # Lua tests, test/*_test.lua
tools/moon-test.sh                       # MoonScript tests, test/moon/*_test.moon
tools/bench.sh bench/class_construct.lua # a benchmark, JIT on and off
```

luatest writes its servers and logs to `_build/var` (`VARDIR`), not `/tmp`.
The tests of `std.threads` and `std.experimental.xchan` start their own
servers with application threads; `STD_TEST_APP_THREADS=0` runs the case
without thread groups. `std.experimental.xchan` has a native part: building
it needs a C compiler (`cc`, gcc or clang). CI runs the pinned 3.9, 3.7.2 and
3.9 without thread groups.

`TT=/path/to/tt` makes the scripts use another tt.

Development dependencies, none of which goes into the package:

| Dependency | Why |
|---|---|
| luatest (and checks, which it requires) | the test runner |
| moonc of go-moonscript, pinned commit, needs Go | compiles the MoonScript tests (`tools/moon-test.sh`) |

## License

BSD-2-Clause, see [LICENSE](LICENSE).

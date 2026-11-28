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

## License

BSD-2-Clause, see [LICENSE](LICENSE).

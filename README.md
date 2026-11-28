# tarantool-stdlib

An alternative standard library for Tarantool 3.x, usable from both Lua and
MoonScript. It lives alongside the built-in modules and does not patch them.

The public API is Lua. Internals may use LuaJIT FFI or native modules in C,
Rust or Zig, built with tt v3, where a benchmark shows it pays off. The
package has no Lua dependencies; native code depends on C libraries only.

Status: design. There is no code yet; the rules every module will follow are in
[CONVENTIONS.md](CONVENTIONS.md) (in Russian).

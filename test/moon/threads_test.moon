-- MoonScript side of std.threads (CONVENTIONS.md: T6): export with a
-- callback, call with an opts literal. Through the TX group, so the server
-- needs no application threads. Every test ends with a bare return.

fio = require 'fio'
t = require 'luatest'
server = require 'luatest.server'

g = t.group 'threads_moon'

has_threads = ->
  package.loaded['threads'] != nil or (pcall require, 'experimental.threads')

g.before_all ->
  t.skip_if not has_threads!, 'no application threads before Tarantool 3.7'
  share = fio.pathjoin fio.cwd!, '.rocks/share/tarantool'
  g.server = server\new
    alias: 'threads_moon'
    env: LUA_PATH: "#{share}/?.lua;#{share}/?/init.lua;;"
  g.server\start!
  return

g.after_all ->
  g.server\drop! if g.server
  return

g.test_export_and_call = ->
  g.server\exec ->
    errors = require 'std.errors'
    threads = require 'std.threads'
    threads.export 'm_echo', (ctx, x) -> return x, (ctx\deadline! != nil)
    ok, v, has_deadline = threads.call 'tx', 'm_echo', {'moon'}, timeout: 5
    if ok == false and errors.is v, 'THREADS_NOT_CONFIGURED'
      return
    t.assert_equals {ok, v, has_deadline}, {true, 'moon', true}
    ok, v = threads.call 'tx', 'm_echo', {'no deadline'}
    t.assert_equals {ok, v}, {true, 'no deadline'}
    return
  return

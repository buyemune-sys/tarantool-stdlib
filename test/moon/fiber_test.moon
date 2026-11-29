-- MoonScript side of std.fiber, std.context and std.sync (T6).
-- Every test ends with a bare return: otherwise its last check is a tail
-- call and the frame of the test is lost from the trace.

t = require 'luatest'
builtin = require 'fiber'
context = require 'std.context'
errors = require 'std.errors'
fiber = require 'std.fiber'
import Event from require 'std.sync'

g = t.group 'fiber_moon'

g.test_spawn_with_opts_and_callback = ->
  task = fiber.spawn name: 'moon', (ctx) -> context.is_context(ctx), 'moon'
  ok, is_ctx, name = task\join timeout: 1
  t.assert_equals {ok, is_ctx, name}, {true, true, 'moon'}
  t.assert_equals task\name!, 'moon'
  return

g.test_spawn_without_opts = ->
  ok, value = (fiber.spawn -> 42)\join!
  t.assert_equals {ok, value}, {true, 42}
  return

g.test_scope_with_fat_arrow = ->
  class Fetcher
    new: (@prefix) =>
    run: (scope) =>
      a = scope\spawn -> @prefix .. 'a'
      b = scope\spawn -> @prefix .. 'b'
      select(2, a\join!), select(2, b\join!)

  fetcher = Fetcher 'x-'
  ok, a, b = fiber.scope timeout: 1, (scope) -> fetcher\run scope
  t.assert_equals {ok, a, b}, {true, 'x-a', 'x-b'}
  return

g.test_scope_fail_fast = ->
  err = box.error.new type: 'MoonError', reason: 'boom'
  started = Event!
  ok, got = fiber.scope (scope) ->
    scope\spawn ->
      started\set!
      builtin.sleep 10
    started\wait!
    scope\spawn -> error err
    return
  t.assert_equals ok, false
  t.assert_equals got.type, 'MoonError'
  return

g.test_event_wait = ->
  ev = Event!
  ctx = context.with_cancel context.background!
  waiter = fiber.spawn -> ev\wait ctx: ctx
  ev\set!
  t.assert_equals {waiter\join!}, {true, true}

  ok, err = ev\wait timeout: 0
  t.assert_equals ok, true, 'still set'
  ev\clear!
  ok, err = ev\wait timeout: 0
  t.assert_equals ok, nil
  t.assert errors.is err, 'TIMEOUT'
  return

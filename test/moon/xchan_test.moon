-- MoonScript side of std.experimental.xchan (CONVENTIONS.md: T6).
-- Every test ends with a bare return.

t = require 'luatest'
errors = require 'std.errors'
import open from require 'std.experimental.xchan'

g = t.group 'xchan_moon'

g.test_open_put_get = ->
  ch = open 'moon_xchan_test', size: 2, max_message: 64, max_bytes: 128
  t.assert_equals {ch\put {id: 1, tags: {'a', 'b'}}, timeout: 1}, {true}
  ok, v = ch\get timeout: 1
  t.assert_equals ok, true
  t.assert_equals v, {id: 1, tags: {'a', 'b'}}
  ok, err = ch\get timeout: 0
  t.assert_equals ok, nil
  t.assert errors.is err, 'TIMEOUT'
  ch\close!
  t.assert_equals {ch\get!}, {false}
  ch\release!
  return

g.test_final = ->
  xchan = require 'std.experimental.xchan'
  ok, err = pcall ->
    class Mine extends xchan.Channel
    return
  t.assert_not ok
  t.assert errors.is err, 'NotExtensible'
  return

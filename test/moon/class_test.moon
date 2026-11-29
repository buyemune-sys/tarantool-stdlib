-- MoonScript side of std.internal.class (CONVENTIONS.md: M1, M1a, M2, T6).
-- Every test ends with a bare return: otherwise its last check is a tail
-- call and the frame of the test is lost from the trace.

t = require 'luatest'
import define from require 'std.internal.class'

g = t.group 'class_moon'

-- A library class that the MoonScript classes below extend.
G = define 'G',
  init: (id) => @id = id
  methods:
    __tostring: => "G#{@id}"
    __eq: (a, b) -> a.id == b.id
    hello: => 'hello from G'

class P extends G
  new: (id) => super id * 10
  __tostring: => "P#{@id}"
  hello: => 'P and ' .. super!

class C extends P

g.test_import = ->
  t.assert_type define, 'function'
  return

g.test_extends_and_super = ->
  c = C 2
  t.assert_equals c.id, 20
  t.assert_equals c\hello!, 'P and hello from G'
  t.assert_is c.__class, C
  t.assert_equals c.__class.__name, 'C'
  t.assert_is C.__parent, P
  return

g.test_metamethods = ->
  t.assert_equals tostring(G 1), 'G1'
  t.assert_equals tostring(P 1), 'P10'
  t.assert_equals tostring(C 1), 'P10'
  t.assert C(1) == C(1)
  t.assert_not C(1) == C(2)
  return

g.test_final_refuses_extends = ->
  F = define 'F', final: true
  ok, err = pcall ->
    class S extends F
    return
  t.assert_not ok
  t.assert_equals err.type, 'NotExtensible'
  t.assert_str_contains err.message, 'class F is final and cannot be extended by S'
  t.assert_str_contains err.trace[1].file, 'class_test'
  return

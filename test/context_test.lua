local t = require('luatest')
local clock = require('clock')
local fiber = require('fiber')

local context = require('std.context')
local ctxcore = require('std.internal.ctxcore')
local errors = require('std.errors')

local g = t.group('context')

local function catch(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'expected an error')
    t.assert(box.error.is(err), 'expected a box.error, got ' .. tostring(err))
    return err
end

local function count(set)
    local n = 0
    for _ in pairs(set) do
        n = n + 1
    end
    return n
end

g.test_background = function()
    local bg = context.background()
    t.assert_is(context.background(), bg)
    t.assert_equals(bg:err(), nil)
    t.assert_equals(bg:deadline(), nil)
    t.assert_equals(bg:remaining(), nil)
    t.assert(context.is_context(bg))
    t.assert_equals(bg.__class.__name, 'Context')
    local err = catch(bg.cancel, bg)
    t.assert_equals(err.base_type, 'IllegalParams')
    err = catch(context.Context)
    t.assert_str_contains(err.message, 'Context cannot be called')
end

g.test_cancel_propagates_down_not_up = function()
    local parent = context.with_cancel(context.background())
    local child = context.with_cancel(parent)
    local grandchild = context.with_value(child, context.Key('k'), 1)
    child:cancel()
    t.assert_equals(parent:err(), nil, 'the parent is untouched')
    t.assert(errors.is(child:err(), 'Cancelled'))
    t.assert(rawequal(grandchild:err(), child:err()), 'the same cause')
    local first = child:err()
    child:cancel()
    parent:cancel()
    t.assert(rawequal(child:err(), first), 'the first cause is final')
end

g.test_child_of_cancelled_parent = function()
    local parent = context.with_cancel(context.background())
    parent:cancel()
    local child = context.with_timeout(parent, 10)
    t.assert(rawequal(child:err(), parent:err()))
end

g.test_deadlines = function()
    local parent = context.with_timeout(context.background(), 10)
    local later = context.with_timeout(parent, 100)
    local earlier = context.with_timeout(parent, 1)
    t.assert_equals(later:deadline(), parent:deadline(), 'the earlier of the two')
    t.assert(earlier:deadline() < parent:deadline())
    t.assert_almost_equals(earlier:remaining(), 1, 0.1)
    local inherited = context.with_cancel(parent)
    t.assert_equals(inherited:deadline(), parent:deadline())

    local now = context.with_timeout(context.background(), 0)
    t.assert(errors.is(now:err(), 'TIMEOUT'))
    t.assert_equals(now:remaining(), 0, 'never below 0')
    local past = context.with_deadline(context.background(), clock.monotonic() - 1)
    t.assert(errors.is(past:err(), 'TIMEOUT'))
end

g.test_deadline_seen_without_yield = function()
    -- fiber.clock() is cached per event loop iteration; the deadline is on
    -- clock.monotonic(), so polling in a loop without a yield sees it.
    local ctx = context.with_timeout(context.background(), 0.01)
    local csw = fiber.self():csw()
    local start = clock.monotonic()
    while ctx:err() == nil and clock.monotonic() - start < 1 do
    end
    t.assert_equals(fiber.self():csw(), csw, 'no yield')
    t.assert(errors.is(ctx:err(), 'TIMEOUT'))
    t.assert(clock.monotonic() - start < 0.5)
end

g.test_expiry_of_parent_reaches_children = function()
    local parent = context.with_timeout(context.background(), 0)
    local child = context.with_cancel(parent)
    t.assert(errors.is(child:err(), 'TIMEOUT'))
    t.assert(errors.is(parent:err(), 'TIMEOUT'))
end

g.test_values = function()
    local A, B = context.Key('id'), context.Key('id')
    local c1 = context.with_value(context.background(), A, 'a')
    local c2 = context.with_value(context.with_cancel(c1), B, 'b')
    t.assert_equals(c2:value(A), 'a', 'found in an ancestor')
    t.assert_equals(c2:value(B), 'b')
    t.assert_equals(c1:value(B), nil, 'keys with the same name do not collide')
    t.assert_equals(tostring(A), 'context.Key(id)')
    t.assert_equals(catch(c1.value, c1, 'id').base_type, 'IllegalParams')
    t.assert_equals(catch(context.with_value, c1, 'id', 1).base_type, 'IllegalParams')
    t.assert_equals(catch(context.with_value, c1, A, nil).base_type, 'IllegalParams')
    t.assert_equals(catch(context.with_value, c1, A, box.NULL).base_type, 'IllegalParams')
end

g.test_misuse = function()
    t.assert_equals(catch(context.with_cancel, {}).base_type, 'IllegalParams')
    t.assert_equals(catch(context.with_timeout, context.background(), -1).base_type, 'IllegalParams')
    t.assert_equals(catch(context.with_timeout, context.background(), 0 / 0).base_type, 'IllegalParams')
    local ctx = context.with_cancel(context.background())
    local err = catch(ctx.err)
    t.assert_str_contains(err.message, 'use a colon')
    t.assert_str_contains(err.trace[1].file, 'context_test.lua')
end

g.test_forgotten_children_do_not_keep_memory = function()
    local parent = context.with_cancel(context.background())
    local rec = ctxcore.state(parent)
    for _ = 1, 100 do
        context.with_cancel(parent)
    end
    collectgarbage('collect')
    collectgarbage('collect')
    t.assert_equals(count(rec.children), 0)
    local kept = context.with_cancel(parent)
    collectgarbage('collect')
    t.assert_equals(count(rec.children), 1)
    kept:cancel()
    t.assert_equals(count(rec.children), 0, 'a cancelled child unlinks itself')
end

g.test_does_not_yield = function()
    local csw = fiber.self():csw()
    local parent = context.with_timeout(context.background(), 10)
    local child = context.with_value(context.with_cancel(parent), context.Key('k'), 1)
    child:err()
    child:remaining()
    parent:cancel()
    t.assert_equals(fiber.self():csw(), csw)
end

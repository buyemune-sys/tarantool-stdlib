local t = require('luatest')
local fiber = require('fiber')

local context = require('std.context')
local ctxcore = require('std.internal.ctxcore')
local errors = require('std.errors')
local sync = require('std.sync')

local g = t.group('sync')

local function catch(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'expected an error')
    t.assert(box.error.is(err), 'expected a box.error, got ' .. tostring(err))
    return err
end

-- Start fn in a joinable fiber and let it run until it waits.
local function go(fn)
    local f = fiber.new(fn)
    f:set_joinable(true)
    fiber.yield()
    return f
end

g.test_set_clear = function()
    local ev = sync.Event()
    t.assert_not(ev:is_set())
    ev:set()
    t.assert(ev:is_set())
    ev:set()
    ev:clear()
    t.assert_not(ev:is_set())
    t.assert_equals(tostring(ev), 'Event(clear)')
    t.assert_equals(ev.__class.__name, 'Event')
end

g.test_wait_set = function()
    local ev = sync.Event()
    ev:set()
    local csw = fiber.self():csw()
    t.assert_equals({ev:wait()}, {true})
    t.assert_equals(fiber.self():csw(), csw, 'no yield when already set')

    ev:clear()
    local f = go(function() return ev:wait() end)
    ev:set()
    t.assert_equals({f:join()}, {true, true})
end

g.test_wait_timeout = function()
    local ev = sync.Event()
    local ok, err = ev:wait({timeout = 0})
    t.assert_equals(ok, nil, 'timeout 0 is a non-blocking probe')
    t.assert(errors.is(err, 'TIMEOUT'))
    t.assert_equals(err.timeout, 0)
    ok, err = ev:wait({timeout = 0.01})
    t.assert_equals(ok, nil)
    t.assert(errors.is_timeout(err))
end

g.test_wakeup_is_not_a_return = function()
    local ev = sync.Event()
    local f = go(function() return ev:wait() end)
    f:wakeup()
    fiber.yield()
    t.assert_equals(f:status(), 'suspended', 'still waiting after a wakeup()')
    ev:set()
    t.assert_equals({f:join()}, {true, true})
end

g.test_set_then_clear_releases_waiters = function()
    local ev = sync.Event()
    local f = go(function() return ev:wait() end)
    ev:set()
    ev:clear()
    t.assert_equals({f:join()}, {true, true}, 'the generation, not the level')
end

g.test_wait_with_context = function()
    local ev = sync.Event()
    local ctx = context.with_cancel(context.background())
    local f = go(function() return ev:wait({ctx = ctx}) end)
    ctx:cancel()
    local ok, r1, r2 = f:join()
    t.assert(ok)
    t.assert_equals(r1, nil)
    t.assert(errors.is(r2, 'Cancelled'))
    t.assert_equals(next(ctxcore.state(ctx).waiters), nil, 'the registration is gone')

    local short = context.with_timeout(context.background(), 0.01)
    local ok2, err2 = ev:wait({ctx = short, timeout = 10})
    t.assert_equals(ok2, nil)
    t.assert(errors.is(err2, 'TIMEOUT'), 'the earlier deadline wins')

    ev:set()
    local done = context.with_cancel(context.background())
    done:cancel()
    t.assert_equals({ev:wait({ctx = done})}, {true}, 'a ready event wins over a cancelled context')
end

g.test_fiber_cancel_propagates = function()
    local ev = sync.Event()
    local ctx = context.with_cancel(context.background())
    local f = go(function() return ev:wait({ctx = ctx}) end)
    f:cancel()
    local ok, err = f:join()
    t.assert_not(ok)
    t.assert_equals(err.base_type, 'FiberIsCancelled')
    t.assert_equals(next(ctxcore.state(ctx).waiters), nil, 'unregistered on the exception too')
end

g.test_misuse = function()
    local ev = sync.Event()
    t.assert_str_contains(catch(ev.wait).message, 'use a colon')
    t.assert_str_contains(catch(ev.wait, ev, {timout = 1}).message, 'unknown option timout')
    t.assert_str_contains(catch(ev.wait, ev, {timeout = -1}).message, 'non-negative number')
    t.assert_str_contains(catch(ev.wait, ev, {ctx = {}}).message, 'must be a context')
end

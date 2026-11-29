-- std.experimental.xchan inside one Lua machine. Across threads:
-- xchan_threads_test.lua.
local t = require('luatest')
local fiber = require('fiber')

local context = require('std.context')
local errors = require('std.errors')
local native = require('std.internal_xchan')
local xchan = require('std.experimental.xchan')

local g = t.group('xchan')

local counter = 0
-- A fresh channel name per test: channels are process-wide.
local function name()
    counter = counter + 1
    return ('xchan_test_%d_%d'):format(counter, math.random(1e9))
end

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

-- A raw native handle, to look at the state: closed, count, bytes, pending,
-- waiters, generation.
local function state(n, opts)
    opts = opts or {}
    local h = native.open(n, opts.size or 1024, opts.max_message or 1024 * 1024,
                          opts.max_bytes or 16 * 1024 * 1024)
    local r = {native.state(h)}
    native.release(h)
    return {closed = r[1], count = r[2], bytes = r[3], pending = r[4], waiters = r[5], generation = r[6]}
end

g.test_put_get = function()
    local ch = xchan.open(name(), {size = 4})
    t.assert_equals(ch.__class.__name, 'Channel')
    t.assert_equals({ch:put({1, 2, x = 'y'})}, {true})
    t.assert_equals({ch:put(false)}, {true})
    t.assert_equals({ch:put(nil)}, {true})
    t.assert_equals({ch:get()}, {true, {1, 2, x = 'y'}})
    t.assert_equals({ch:get()}, {true, false})
    local ok, v = ch:get()
    t.assert_equals(ok, true)
    t.assert_equals(type(v), 'nil', 'nil arrives as nil')
    local ok2, err = ch:get({timeout = 0})
    t.assert_equals(ok2, nil, 'timeout 0 is a non-blocking probe')
    t.assert(errors.is(err, 'TIMEOUT'))
    ch:release()
end

g.test_tagged_values = function()
    -- nil, booleans and strings cross as they are; the rest by msgpack.
    local ch = xchan.open(name(), {size = 16})
    local big = 18446744073709551615ULL
    local values = {nil, box.NULL, false, true, '', 'bytes\0with nul', 0, -1.5, 2 ^ 53, big,
                    {1, nil, 3}, setmetatable({}, {__serialize = 'map'})}
    local n = 12
    for i = 1, n do
        t.assert_equals({ch:put(values[i])}, {true})
    end
    local got = {}
    for i = 1, n do
        local ok, v = ch:get()
        t.assert_equals(ok, true)
        got[i] = v
    end
    t.assert_equals(type(got[1]), 'nil')
    t.assert_equals(type(got[2]), 'cdata', 'box.NULL stays box.NULL')
    t.assert(got[2] == nil)
    t.assert_equals(got[3], false)
    t.assert_equals(got[4], true)
    t.assert_equals(got[5], '')
    t.assert_equals(got[6], 'bytes\0with nul')
    t.assert_equals(got[7], 0)
    t.assert_equals(got[8], -1.5)
    t.assert_equals(got[9], 2 ^ 53)
    t.assert_equals(got[10], big, 'a wide uint64_t stays exact')
    t.assert_equals(got[11][1], 1)
    t.assert(got[11][2] == nil)
    t.assert_equals(got[11][3], 3)
    t.assert_equals(got[12], {})
    ch:release()
end

g.test_reload_keeps_channels = function()
    -- luaopen resets nothing: a reload of the modules sees the same channel,
    -- and a handle made before it keeps working.
    local n = name()
    local before = xchan.open(n)
    before:put('across the reload')
    package.loaded['std.experimental.xchan'] = nil
    package.loaded['std.internal_xchan'] = nil
    local reloaded = require('std.experimental.xchan')
    local after = reloaded.open(n)
    t.assert_equals(after:generation(), before:generation())
    t.assert_equals({after:get()}, {true, 'across the reload'})
    before:put('old handle')
    t.assert_equals({after:get()}, {true, 'old handle'})
    before:release()
    after:release()
    package.loaded['std.experimental.xchan'] = xchan
end

g.test_does_not_yield_when_ready = function()
    local ch = xchan.open(name(), {size = 4})
    local csw = fiber.self():csw()
    ch:put(1)
    ch:get()
    t.assert_equals(fiber.self():csw(), csw)
    ch:release()
end

g.test_full_put_waits_and_times_out = function()
    local n = name()
    local ch = xchan.open(n, {size = 1})
    ch:put(1)
    local ok, err = ch:put(2, {timeout = 0.01})
    t.assert_equals(ok, nil)
    t.assert(errors.is_timeout(err))
    t.assert_equals(state(n, {size = 1}).pending, 0, 'the reservation is given back')

    local f = go(function() return ch:put(3, {timeout = 5}) end)
    t.assert_equals(state(n, {size = 1}).waiters, 1)
    t.assert_equals({ch:get()}, {true, 1})
    t.assert_equals({f:join()}, {true, true})
    t.assert_equals({ch:get()}, {true, 3})
    ch:release()
end

g.test_two_waiters_one_vm = function()
    -- A woken waiter does not consume the signal: two items put without a
    -- yield reach two waiters.
    local ch = xchan.open(name(), {size = 4})
    local a = go(function() return ch:get({timeout = 5}) end)
    local b = go(function() return ch:get({timeout = 5}) end)
    ch:put('x')
    ch:put('y')
    local _, ok_a, va = a:join()
    local _, ok_b, vb = b:join()
    t.assert_equals(ok_a, true)
    t.assert_equals(ok_b, true)
    t.assert_items_equals({va, vb}, {'x', 'y'})
    ch:release()
end

g.test_wakeup_is_not_a_return = function()
    local ch = xchan.open(name(), {size = 4})
    local f = go(function() return ch:get({timeout = 5}) end)
    f:wakeup()
    fiber.yield()
    t.assert_equals(f:status(), 'suspended', 'still waiting after a wakeup()')
    ch:put('v')
    t.assert_equals({f:join()}, {true, true, 'v'})
    ch:release()
end

g.test_close_on_empty_and_on_full = function()
    local ch = xchan.open(name(), {size = 4})
    local getter = go(function() return ch:get({timeout = 5}) end)
    ch:close()
    t.assert_equals({getter:join()}, {true, false}, 'a waiting get on an empty channel')
    t.assert(ch:is_closed())
    local ok, err = ch:put(1)
    t.assert_equals(ok, nil)
    t.assert(errors.is(err, 'Closed'))
    t.assert_equals(err.channel, ch:name())
    ch:release()

    local n = name()
    local full = xchan.open(n, {size = 1})
    full:put('kept')
    local putter = go(function() return full:put('lost', {timeout = 5}) end)
    full:close()
    local _, ok2, err2 = putter:join()
    t.assert_equals(ok2, nil)
    t.assert(errors.is(err2, 'Closed'), 'a waiting put on a full channel')
    t.assert_equals({full:get()}, {true, 'kept'}, 'what is left can be read')
    t.assert_equals({full:get()}, {false})
    t.assert_equals(state(n, {size = 1}).count, 0)
    full:release()
end

g.test_reopen_and_late_close = function()
    local n = name()
    local old = xchan.open(n)
    old:close()
    local new = xchan.open(n)
    t.assert_not_equals(new:generation(), old:generation())
    old:close()
    t.assert_not(new:is_closed(), 'a late close of the old handle does not touch the new channel')
    new:put(1)
    t.assert_equals({new:get()}, {true, 1})
    old:release()
    new:release()
end

g.test_release_and_gc = function()
    local n = name()
    local a = xchan.open(n)
    local b = xchan.open(n)
    a:put('stays')
    a:release()
    a:release()
    t.assert_str_contains(catch(a.put, a, 1).message, 'released')
    t.assert_equals({b:get()}, {true, 'stays'}, 'release drops one handle only')

    -- A collected handle is released, not closed, at the next call.
    local gen = b:generation()
    local c = xchan.open(n)
    c:put('also stays')
    c = nil -- luacheck: ignore
    collectgarbage('collect')
    collectgarbage('collect')
    native.drain()
    t.assert_not(b:is_closed(), 'the GC does not close the channel for others')
    t.assert_equals({b:get()}, {true, 'also stays'})
    b:release()

    -- The last handle gone: the channel is destroyed, a new open makes a
    -- new one.
    local d = xchan.open(n)
    t.assert_not_equals(d:generation(), gen)
    d:release()
end

g.test_context = function()
    local ch = xchan.open(name(), {size = 4})
    local ctx = context.with_cancel(context.background())
    local f = go(function() return ch:get({ctx = ctx}) end)
    ctx:cancel()
    local _, ok, err = f:join()
    t.assert_equals(ok, nil)
    t.assert(errors.is(err, 'Cancelled'))

    local short = context.with_timeout(context.background(), 0.01)
    local ok2, err2 = ch:get({ctx = short, timeout = 10})
    t.assert_equals(ok2, nil)
    t.assert(errors.is(err2, 'TIMEOUT'), 'the earlier deadline wins')

    ch:put('ready')
    local done = context.with_cancel(context.background())
    done:cancel()
    t.assert_equals({ch:get({ctx = done})}, {true, 'ready'}, 'a ready value wins over a cancelled context')
    ch:release()
end

g.test_fiber_cancel = function()
    local n = name()
    local ch = xchan.open(n, {size = 1})
    ch:put(1)
    local f = go(function() return ch:put(2) end)
    f:cancel()
    local ok, err = f:join()
    t.assert_not(ok)
    t.assert_equals(err.base_type, 'FiberIsCancelled')
    local st = state(n, {size = 1})
    t.assert_equals(st.pending, 0, 'the reservation is given back on the exception')
    t.assert_equals(st.waiters, 0)

    t.assert_equals({ch:get()}, {true, 1})
    local h = go(function() return ch:get() end)
    t.assert_equals(state(n, {size = 1}).waiters, 1, 'parked on an empty channel')
    h:cancel()
    t.assert_equals(select(2, h:join()).base_type, 'FiberIsCancelled')
    t.assert_equals(state(n, {size = 1}).waiters, 0)
    ch:release()
end

g.test_budget_and_misuse = function()
    local ch = xchan.open(name(), {size = 10, max_message = 10, max_bytes = 20})
    t.assert_equals({ch:put('1234567')}, {true})
    t.assert_equals({ch:put('1234567')}, {true})
    local ok, err = ch:put('1234567')
    t.assert_equals(ok, nil)
    t.assert(errors.is(err, 'Overflow'), 'at once, without waiting')
    t.assert_equals(err.max_bytes, 20)
    t.assert_str_contains(catch(ch.put, ch, string.rep('x', 20)).message, 'max_message')
    t.assert_str_contains(catch(ch.put, ch, function() end).message, 'cannot be encoded')
    t.assert_str_contains(catch(ch.put, ch, {nested = {ch}}).message, 'class Channel cannot cross')
    t.assert_str_contains(catch(ch.get, ch, {timout = 1}).message, 'unknown option timout')
    t.assert_str_contains(catch(ch.get).message, 'use a colon')
    t.assert_str_contains(catch(xchan.open, '').message, 'channel name expected')
    t.assert_str_contains(catch(xchan.open, 'x', {size = 0}).message, 'positive integer')
    t.assert_str_contains(catch(xchan.open, 'x', {max_message = 30, max_bytes = 20}).message, 'over max_bytes')
    t.assert_str_contains(catch(xchan.open, ch:name(), {size = 11}).message, 'is open with size 10')
    t.assert_str_contains(catch(xchan.Channel).message, 'use xchan.open')
    t.assert_str_contains(catch(function() return xchan.opne end).message, 'has no field opne')
    ch:release()
end

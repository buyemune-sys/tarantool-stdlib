-- The parts of std.internal.rpc that need no application threads: the wire
-- format, the refusal of objects and the outcome at the caller (T5: internal
-- code tested on its own).

local t = require('luatest')
local msgpack = require('msgpack')

local context = require('std.context')
local errors = require('std.errors')
local rpc = require('std.internal.rpc')
local sync = require('std.sync')

local g = t.group('internal_rpc')

local function round_trip(value)
    return (msgpack.decode(msgpack.encode(value)))
end

local function values(...)
    return select('#', ...), {...}
end

g.test_wire_keeps_arity = function()
    local cases = {
        {n = 0},
        {n = 1},
        {n = 4, false, nil, box.NULL, nil},
        {n = 3, 1, 'x', {a = 1}},
    }
    for _, case in ipairs(cases) do
        local back = rpc.unpack_values(round_trip(rpc.pack_values(case.n, case)))
        t.assert_equals(back.n, case.n)
        for i = 1, case.n do
            t.assert_equals(type(back[i]), type(case[i]), ('position %d of %d'):format(i, case.n))
        end
    end
end

g.test_outcome = function()
    local ok_env = {ok = true, values = round_trip(rpc.pack_values(3, {n = 3, 1, nil, box.NULL}))}
    local n, r = values(rpc.outcome(true, true, {{ok_env}}))
    t.assert_equals(n, 4)
    t.assert_equals(r[1], true)
    t.assert_equals(r[2], 1)
    t.assert_equals(type(r[3]), 'nil')
    t.assert_equals(type(r[4]), 'cdata')

    local busy = box.error.new({type = 'Busy', reason = 'busy'})
    n, r = values(rpc.outcome(true, true, {{{ok = false, err = busy}}}))
    t.assert_equals(n, 2)
    t.assert_equals(r[1], false)
    t.assert(errors.is(r[2], 'Busy'))

    -- The call's deadline seen first in the thread: the TIMEOUT of the wait.
    local remote = box.error.new({code = box.error.TIMEOUT, reason = 'context deadline exceeded'})
    n, r = values(rpc.outcome(true, true, {{{ok = false, expired = true, err = remote}}}))
    t.assert_equals(n, 2)
    t.assert_equals(r[1], nil)
    t.assert(errors.is(r[2], 'TIMEOUT'))
    t.assert(errors.is(r[2].prev, 'TIMEOUT'))

    -- The built-in call failed: its error as it is.
    local no_fn = box.error.new(box.error.NO_SUCH_FUNCTION, 'f')
    n, r = values(rpc.outcome(true, false, no_fn))
    t.assert_equals(r[1], false)
    t.assert(errors.is(r[2], 'NO_SUCH_FUNCTION'))
    n, r = values(rpc.outcome(true, true, {}))
    t.assert_equals(r[1], false)
    t.assert_str_contains(r[2].message, 'malformed')
end

g.test_refuses_objects = function()
    local cases = {
        context.background(),
        {deep = {deeper = {sync.Event()}}},
        function() end,
        {[context.with_cancel(context.background())] = 1},
    }
    for _, value in ipairs(cases) do
        local ok, err = pcall(rpc.check_sendable, 'test', value)
        t.assert_not(ok)
        t.assert_equals(err.base_type, 'IllegalParams')
        t.assert_str_contains(err.message, 'cannot be sent to another thread')
    end
    local cyclic = {}
    cyclic.self = cyclic
    rpc.check_sendable('test', {1, 'x', box.NULL, 1ULL, cyclic})
end

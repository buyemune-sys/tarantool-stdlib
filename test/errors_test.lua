local t = require('luatest')
local fiber = require('fiber')
local msgpack = require('msgpack')

local errors = require('std.errors')
local raise = require('std.internal.raise')

local g = t.group('errors')

-- The error after msgpack encode and decode. decode also returns the
-- position, hence the parentheses.
local function round_trip(err)
    return (msgpack.decode(msgpack.encode(err)))
end

-- The box.error thrown by fn.
local function catch(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'expected an error')
    t.assert(box.error.is(err), 'expected a box.error, got ' .. tostring(err))
    return err
end

-- Run fn in a joinable fiber, cancel it once it waits, and join it.
local function cancel_while(fn)
    local f = fiber.new(fn)
    f:set_joinable(true)
    fiber.yield()
    f:cancel()
    return f:join()
end

-- Tarantool's own errors of several base types.
local function native_errors()
    local timed_out = select(2, (function()
        local f = fiber.new(fiber.sleep, 10)
        f:set_joinable(true)
        local ok, err = f:join(0.001)
        f:cancel()
        return ok, err
    end)())
    local luajit = select(2, (function()
        local f = fiber.new(error, 'boom')
        f:set_joinable(true)
        return f:join()
    end)())
    return {
        no_such_space = catch(box.error, box.error.NO_SUCH_SPACE, 'foo'),
        timed_out = timed_out,
        luajit = luajit,
        illegal_params = box.error.new(box.error.ILLEGAL_PARAMS, 'bad'),
        system = box.error.new({code = box.error.SYSTEM, reason = 'x'}),
    }
end

g.test_native_kinds = function()
    local e = native_errors()
    t.assert_equals(errors.kind(e.no_such_space), 'NO_SUCH_SPACE')
    t.assert(errors.is(e.no_such_space, 'NO_SUCH_SPACE'))
    t.assert(errors.is(e.no_such_space, 'ClientError'))
    t.assert_not(errors.is(e.no_such_space, 'TIMEOUT'))

    t.assert_equals(e.timed_out.base_type, 'TimedOut')
    t.assert_equals(errors.kind(e.timed_out), 'TimedOut')
    t.assert(errors.is_timeout(e.timed_out))

    t.assert_equals(e.luajit.base_type, 'LuajitError')
    t.assert_equals(errors.kind(e.luajit), 'LuajitError')

    t.assert_equals(errors.kind(e.illegal_params), 'IllegalParams')
    t.assert_not(errors.is_timeout(e.no_such_space))
end

g.test_kind_is_consistent = function()
    local samples = native_errors()
    samples.timeout = raise.new('TIMEOUT', 'waited too long', {timeout = 1.5})
    samples.cancelled = raise.new('Cancelled', 'cancelled')
    samples.custom = box.error.new({type = 'MyAppError', reason = 'x'})
    samples.custom_like_builtin = box.error.new({type = 'TimedOut', reason = 'x'})
    samples.custom_upper = box.error.new({type = 'TIMEOUT', reason = 'x'})
    samples.unknown_code = box.error.new({code = 99999, reason = 'x'})
    for name, err in pairs(samples) do
        for _, e in ipairs({err, round_trip(err)}) do
            local kind = errors.kind(e)
            t.assert_type(kind, 'string', name)
            t.assert(errors.is(e, kind), ('%s: is(e, %s)'):format(name, kind))
        end
    end
    t.assert_equals(errors.kind(samples.unknown_code), 'ClientError')
end

g.test_library_kinds = function()
    local timeout = raise.new('TIMEOUT', 'semaphore acquire timed out', {timeout = 1.5})
    t.assert_equals(timeout.base_type, 'ClientError')
    t.assert_equals(timeout.code, box.error.TIMEOUT)
    t.assert_equals(timeout.message, 'semaphore acquire timed out')
    t.assert_equals(timeout.timeout, 1.5)
    t.assert(errors.is(timeout, 'TIMEOUT'))
    t.assert(errors.is_timeout(timeout))

    local cancelled = raise.new('Cancelled', 'the task was cancelled')
    t.assert_equals(cancelled.base_type, 'CustomError')
    t.assert_equals(errors.kind(cancelled), 'Cancelled')
    t.assert_equals(errors.kind(round_trip(cancelled)), 'Cancelled')

    local misuse = catch(raise.misuse, 'bad %s', 'thing')
    t.assert_equals(misuse.base_type, 'IllegalParams')
    t.assert_equals(misuse.message, 'bad thing')
    -- Locally the code is 0, after msgpack 1; the base type is what is
    -- checked.
    t.assert(errors.is(misuse, 'IllegalParams'))
    t.assert(errors.is(round_trip(misuse), 'IllegalParams'))
end

g.test_forged_name_and_type = function()
    local forged_name = box.error.new({code = box.error.TUPLE_FOUND, reason = 'not a timeout', name = 'TIMEOUT'})
    local hidden_name = box.error.new({code = box.error.TIMEOUT, reason = 'a timeout', name = 'WRONG'})
    local custom_code = box.error.new({type = 'Mine', code = box.error.TIMEOUT, reason = 'x'})
    local custom_client = box.error.new({type = 'ClientError', reason = 'x'})
    local custom_timed_out = box.error.new({type = 'TimedOut', reason = 'x'})
    for _, rt in ipairs({false, true}) do
        local function v(e) return rt and round_trip(e) or e end
        t.assert_not(errors.is(v(forged_name), 'TIMEOUT'))
        t.assert_not(errors.is_timeout(v(forged_name)))
        t.assert_equals(errors.kind(v(forged_name)), 'TUPLE_FOUND')

        t.assert(errors.is(v(hidden_name), 'TIMEOUT'))
        t.assert(errors.is_timeout(v(hidden_name)))
        t.assert_equals(errors.kind(v(hidden_name)), 'TIMEOUT')

        t.assert_not(errors.is(v(custom_code), 'TIMEOUT'))
        t.assert_not(errors.is_timeout(v(custom_code)))
        t.assert_equals(errors.kind(v(custom_code)), 'Mine')

        t.assert_not(errors.is(v(custom_client), 'ClientError'))
        t.assert_equals(errors.kind(v(custom_client)), 'CustomError')
        t.assert_not(errors.is(v(custom_timed_out), 'TimedOut'))
        t.assert_not(errors.is_timeout(v(custom_timed_out)))
        t.assert_equals(errors.kind(v(custom_timed_out)), 'CustomError')
    end
end

g.test_luajit_error_union = function()
    local native = native_errors().luajit
    local _, wrapped = errors.pcall(error, 'plain')
    local third_party = box.error.new({type = 'LuajitError', reason = 'x'})
    for _, e in ipairs({native, wrapped, third_party, round_trip(wrapped)}) do
        t.assert_equals(errors.kind(e), 'LuajitError')
        t.assert(errors.is(e, 'LuajitError'))
    end
end

g.test_prev_links = function()
    local outer = box.error.new({type = 'Outer', reason = 'outer'})
    local inner = box.error.new({code = box.error.TIMEOUT, reason = 'inner'})
    outer:set_prev(inner)
    -- box.error.is(outer.prev) is false in Tarantool 3.9; errors.* take it.
    t.assert_not(box.error.is(outer.prev))
    t.assert(errors.is(outer.prev, 'TIMEOUT'))
    t.assert_equals(errors.kind(outer.prev), 'TIMEOUT')
    t.assert(errors.is_timeout(outer.prev))
    t.assert_equals(errors.kind(round_trip(outer).prev), 'TIMEOUT')
    local ok, thrown = pcall(errors.must, nil, outer.prev)
    t.assert_not(ok, 'a prev link is a failure for must')
    t.assert_equals(thrown.message, 'inner')
    local _, got = errors.pcall(error, outer.prev)
    t.assert_equals(errors.kind(got), 'TIMEOUT', 'not normalized to LuajitError')
end

g.test_is_arguments = function()
    t.assert_not(errors.is('a string', 'ClientError'))
    t.assert_not(errors.is(nil, 'ClientError'))
    t.assert_equals(errors.kind('a string'), nil)
    t.assert_not(errors.is_timeout(nil))
    local err = catch(errors.is, box.error.new({type = 'X', reason = 'x'}), nil)
    t.assert_equals(err.base_type, 'IllegalParams')
    err = catch(errors.is, nil, 'NO_SUCH_THING')
    t.assert_str_contains(err.message, 'box.error has no code NO_SUCH_THING')
    t.assert_str_contains(err.trace[1].file, 'errors_test.lua')
end

g.test_must = function()
    local err = box.error.new({type = 'X', reason = 'x'})
    t.assert_equals({errors.must(false)}, {false})
    t.assert_equals(select('#', errors.must(nil)), 1)
    t.assert_equals(select('#', errors.must()), 0)
    local a, b = errors.must(true, err)
    t.assert_equals(a, true)
    t.assert_is(b, err)
    t.assert_equals(select('#', errors.must(1, nil, 3, nil)), 4)
    local thrown = catch(errors.must, nil, err)
    t.assert_is(thrown, err)
    -- box.NULL is not nil: not a failure (E2).
    t.assert_equals(select('#', errors.must(box.NULL, err)), 2)
end

g.test_pcall_results = function()
    local r = {errors.pcall(function() return 1, nil, 3, nil end)}
    t.assert_equals(select('#', errors.pcall(function() return 1, nil, 3, nil end)), 5)
    t.assert_equals(r[1], true)
    t.assert_equals(r[2], 1)
    t.assert_equals(r[4], 3)

    local err = box.error.new({type = 'X', reason = 'x'})
    local ok, got = errors.pcall(error, err)
    t.assert_equals(ok, false)
    t.assert_is(got, err)

    local callable = setmetatable({}, {__call = function(_, x) return x * 2 end})
    t.assert_equals({errors.pcall(callable, 21)}, {true, 42})
end

g.test_pcall_normalizes_lua_errors = function()
    local called = false
    local tricky = setmetatable({}, {__tostring = function() called = true; error('no') end})
    local cases = {
        {'plain', 'plain'},
        {nil, 'nil'},
        {false, 'false'},
        {42, '42'},
        {tricky, 'a Lua error of type table'},
    }
    for _, case in ipairs(cases) do
        local ok, err = errors.pcall(error, case[1], 0)
        t.assert_equals(ok, false)
        t.assert_equals(errors.kind(err), 'LuajitError')
        t.assert_equals(err.message, case[2])
        t.assert_equals(err.trace or {}, {}, 'no trace')
    end
    t.assert_not(called, 'no __tostring of the thrown value runs')
end

g.test_pcall_misuse = function()
    local err = catch(errors.pcall, 42)
    t.assert_equals(err.base_type, 'IllegalParams')
    t.assert_str_contains(err.message, 'function expected, got number')
end

g.test_pcall_rethrows_cancellation = function()
    local ok, err = cancel_while(function()
        return errors.pcall(fiber.sleep, 10)
    end)
    t.assert_not(ok)
    t.assert_equals(err.base_type, 'FiberIsCancelled')
end

g.test_pcall_rethrows_caught_cancellation = function()
    -- fn catches the cancellation itself and returns: still cancelled (E9).
    local ok, err = cancel_while(function()
        return errors.pcall(function()
            pcall(fiber.sleep, 10)
            return 'done'
        end)
    end)
    t.assert_not(ok)
    t.assert_equals(err.base_type, 'FiberIsCancelled')
end

g.test_does_not_yield = function()
    -- native_errors makes fibers: before the count is taken.
    local e = native_errors().no_such_space
    local self = fiber.self()
    local csw = self:csw()
    errors.is(e, 'NO_SUCH_SPACE')
    errors.kind(e)
    errors.is_timeout(e)
    errors.must(1, 2)
    pcall(errors.must, nil, e)
    errors.pcall(error, 'x')
    t.assert_equals(self:csw(), csw)
end

g.test_module_is_strict = function()
    local err = catch(function() return errors.is_timout end)
    t.assert_equals(err.base_type, 'IllegalParams')
    t.assert_str_contains(err.message, 'module std.errors has no field is_timout')
end

g.test_internal_error = function()
    -- A bug of the library is thrown as InternalError (E10), not a string.
    local ok, err = pcall(raise.new, 'NoSuchKind', 'x')
    t.assert_not(ok)
    t.assert(box.error.is(err))
    t.assert_equals(errors.kind(err), 'InternalError')
    t.assert_str_contains(err.message, 'unknown error kind "NoSuchKind"')
    ok, err = pcall(raise.new, 'Cancelled', 'x', {Bad = 1})
    t.assert_not(ok)
    t.assert_equals(errors.kind(err), 'InternalError')
end

local t = require('luatest')
local builtin = require('fiber')

local context = require('std.context')
local errors = require('std.errors')
local fiber = require('std.fiber')
local sync = require('std.sync')

local g = t.group('fiber')

local function catch(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'expected an error')
    t.assert(box.error.is(err), 'expected a box.error, got ' .. tostring(err))
    return err
end

local function count_fibers(name)
    local n = 0
    for _, info in pairs(builtin.info({backtrace = false})) do
        if info.name == name then
            n = n + 1
        end
    end
    return n
end

-- A task that waits on a builtin sleep, which knows nothing of contexts:
-- only a forced cancellation ends it early.
local function blocked(started)
    return function()
        if started then
            started:set()
        end
        builtin.sleep(10)
        return 'woke up'
    end
end

g.test_spawn_join = function()
    local task = fiber.spawn(function() return 1, nil, 3, nil end)
    t.assert_equals(task:status(), 'running')
    t.assert_equals(select('#', task:join()), 5, 'true plus four values, trailing nil kept')
    local ok, a, b, c = task:join()
    t.assert_equals({ok, a, b, c}, {true, 1, nil, 3})
    t.assert_equals(task:status(), 'done')

    local value = {}
    local same = fiber.spawn({name = 'same'}, function() return value end)
    t.assert_is(select(2, same:join()), value)
    t.assert_is(select(2, same:join()), value, 'a repeated join gives the same value')
    t.assert_equals(same:name(), 'same')
    t.assert_equals(same.__class.__name, 'Task')
end

g.test_spawn_does_not_yield = function()
    local csw = builtin.self():csw()
    local task = fiber.spawn(function() return 1 end)
    t.assert_equals(builtin.self():csw(), csw)
    task:join()
end

g.test_failed_task = function()
    local err = box.error.new({type = 'MyError', reason = 'boom'})
    local ok, got = fiber.spawn(function() error(err) end):join()
    t.assert_equals(ok, false)
    t.assert_is(got, err, 'the error as it is, not wrapped')

    local ok2, got2 = fiber.spawn(function() error('plain', 0) end):join()
    t.assert_equals(ok2, false)
    t.assert_equals(errors.kind(got2), 'LuajitError')
    t.assert_equals(got2.message, 'plain')
end

g.test_join_timeout = function()
    local release = sync.Event()
    local task = fiber.spawn(function() release:wait() return 'late' end)
    local ok, err = task:join({timeout = 0.01})
    t.assert_equals(ok, nil, 'the wait failed, not the task')
    t.assert(errors.is(err, 'TIMEOUT'))
    t.assert_equals(task:status(), 'running', 'a join timeout does not cancel the task')
    release:set()
    t.assert_equals({task:join()}, {true, 'late'})

    -- A task that itself fails with a timeout gives false, not nil.
    local timed_out = box.error.new({code = box.error.TIMEOUT, reason = 'inner'})
    local ok2, err2 = fiber.spawn(function() error(timed_out) end):join()
    t.assert_equals(ok2, false)
    t.assert_is(err2, timed_out)
end

g.test_self_join = function()
    local holder = {}
    local ready = sync.Event()
    holder.task = fiber.spawn(function()
        ready:wait()
        return pcall(holder.task.join, holder.task)
    end)
    ready:set()
    local ok, pcall_ok, err = holder.task:join()
    t.assert_equals(ok, true)
    t.assert_equals(pcall_ok, false)
    t.assert_equals(err.base_type, 'IllegalParams')
    t.assert_str_contains(err.message, 'cannot join itself')
end

g.test_cancel = function()
    local started = sync.Event()
    local task = fiber.spawn(blocked(started))
    started:wait()
    task:cancel()
    local ok, err = task:join()
    t.assert_equals(ok, false)
    t.assert(errors.is(err, 'Cancelled'))
    t.assert(errors.is(err.prev, 'Cancelled'), 'the cause is in prev')
    t.assert_equals(task:status(), 'cancelled')
    task:cancel()
    t.assert_equals(task:status(), 'cancelled', 'idempotent')

    local done = fiber.spawn(function() return 1 end)
    done:join()
    done:cancel()
    t.assert_equals({done:join()}, {true, 1}, 'cancel of a finished task does nothing')
end

g.test_cancel_before_start = function()
    local called = false
    local task = fiber.spawn(function() called = true end)
    task:cancel()
    local ok, err = task:join()
    t.assert_equals(ok, false)
    t.assert(errors.is(err, 'Cancelled'))
    t.assert_not(called, 'fn is not called')
end

g.test_context_cancel_forces_the_task = function()
    local ctx = context.with_cancel(context.background())
    local started = sync.Event()
    local task = fiber.spawn({ctx = ctx}, blocked(started))
    started:wait()
    ctx:cancel()
    local ok, err = task:join()
    t.assert_equals(ok, false)
    t.assert(errors.is(err, 'Cancelled'))
    t.assert(err.prev == ctx:err(), 'the cause is the context')
end

g.test_deadline_forces_the_task = function()
    local ctx = context.with_timeout(context.background(), 0.05)
    local started = sync.Event()
    local task = fiber.spawn({ctx = ctx}, blocked(started))
    started:wait()
    local ok, err = task:join()
    t.assert_equals(ok, false)
    t.assert(errors.is(err, 'Cancelled'))
    t.assert(errors.is(err.prev, 'TIMEOUT'))
end

g.test_one_watchdog_per_deadline = function()
    local before = count_fibers('std.context.deadline')
    local ctx = context.with_timeout(context.background(), 100)
    local release = sync.Event()
    local tasks = {}
    for i = 1, 5 do
        tasks[i] = fiber.spawn({ctx = ctx}, function() release:wait() return i end)
    end
    builtin.yield()
    t.assert_equals(count_fibers('std.context.deadline') - before, 1)
    release:set()
    for i = 1, 5 do
        tasks[i]:join()
    end
    builtin.yield()
    t.assert_equals(count_fibers('std.context.deadline') - before, 0,
                    'the watchdog stops with the last task, long before the deadline')
    -- A new task on the same context gets a new watchdog.
    local again = fiber.spawn({ctx = ctx}, function() return 1 end)
    builtin.yield()
    again:join()
    builtin.yield()
    t.assert_equals(count_fibers('std.context.deadline') - before, 0)
end

g.test_fan_out_from_cancelled_initiator = function()
    local ctx = context.with_cancel(context.background())
    local started_a, started_b = sync.Event(), sync.Event()
    local a = fiber.spawn({ctx = ctx}, blocked(started_a))
    local b = fiber.spawn({ctx = ctx}, blocked(started_b))
    started_a:wait()
    started_b:wait()
    local initiator = builtin.new(function()
        -- Cancelling oneself throws at once (luaT testcancel in
        -- lbox_fiber_cancel), hence the pcall.
        pcall(builtin.self().cancel, builtin.self())
        ctx:cancel()
    end)
    initiator:set_joinable(true)
    initiator:join()
    -- Both are interrupted at once, not after their 10 s sleep: the forced
    -- cancellation reached both, not only the logical one.
    t.assert_equals({(a:join({timeout = 1}))}, {false})
    t.assert_equals({(b:join({timeout = 1}))}, {false}, 'the fan-out does not stop at the first')
    t.assert_equals(a:status(), 'cancelled')
    t.assert_equals(b:status(), 'cancelled')
end

g.test_raw_fiber_cancel_is_a_cancellation = function()
    -- The task's fiber is cancelled past its context, and fn catches the
    -- cancellation and returns: the task is still cancelled (E9).
    local started = sync.Event()
    local raw
    local task = fiber.spawn(function()
        raw = builtin.self()
        started:set()
        pcall(builtin.sleep, 10)
        return 'caught it'
    end)
    started:wait()
    raw:cancel()
    local ok, err = task:join()
    t.assert_equals(ok, false)
    t.assert(errors.is(err, 'Cancelled'))
    t.assert_equals(task:status(), 'cancelled')
end

g.test_task_cancels_an_ancestor = function()
    local parent = context.with_cancel(context.background())
    local started = sync.Event()
    local sibling = fiber.spawn({ctx = parent}, blocked(started))
    started:wait()
    local canceller = fiber.spawn({ctx = parent}, function()
        parent:cancel()
        return 'after'
    end)
    t.assert_equals((sibling:join()), false)
    local ok, err = canceller:join()
    t.assert_equals(ok, false, 'its own context is cancelled: the task is cancelled')
    t.assert(errors.is(err, 'Cancelled'))
end

g.test_task_without_handle_survives_gc = function()
    local done = sync.Event()
    local release = sync.Event()
    fiber.spawn(function()
        release:wait()
        done:set()
    end)
    collectgarbage('collect')
    collectgarbage('collect')
    release:set()
    t.assert_equals({done:wait({timeout = 1})}, {true})
end

g.test_sleep = function()
    local f = builtin.new(function() return fiber.sleep(0.05) end)
    f:set_joinable(true)
    builtin.yield()
    f:wakeup()
    local t0 = require('clock').monotonic()
    local ok, r = f:join()
    t.assert(ok)
    t.assert_equals(r, true)
    t.assert(require('clock').monotonic() - t0 > 0.03, 'a wakeup does not end it early')

    local ctx = context.with_cancel(context.background())
    local s = builtin.new(function() return fiber.sleep(100, {ctx = ctx}) end)
    s:set_joinable(true)
    builtin.yield()
    ctx:cancel()
    local _, r1, r2 = s:join()
    t.assert_equals(r1, nil)
    t.assert(errors.is(r2, 'Cancelled'))

    local short = context.with_timeout(context.background(), 0.01)
    local ok3, err3 = fiber.sleep(100, {ctx = short})
    t.assert_equals(ok3, nil)
    t.assert(errors.is(err3, 'TIMEOUT'))

    t.assert_equals({fiber.sleep(0)}, {true})
    t.assert_equals(catch(fiber.sleep, -1).base_type, 'IllegalParams')
end

g.test_misuse = function()
    t.assert_str_contains(catch(fiber.spawn).message, 'callback expected')
    t.assert_str_contains(catch(fiber.spawn, {nmae = 'x'}, function() end).message, 'unknown option nmae')
    t.assert_str_contains(catch(fiber.Task).message, 'Task cannot be called')
    t.assert_str_contains(catch(fiber.Scope).message, 'Scope cannot be called')
    local task = fiber.spawn(function() end)
    t.assert_str_contains(catch(task.join).message, 'use a colon')
    task:join()
    -- A callable table is a callback (A5a).
    local callable = setmetatable({}, {__call = function(_, ctx) return context.is_context(ctx) end})
    t.assert_equals({fiber.spawn(callable):join()}, {true, true})
end

-- Scopes.

g.test_scope_success = function()
    local ok, a, b = fiber.scope(function(scope)
        local ta = scope:spawn(function() return 'a' end)
        local tb = scope:spawn(function() return 'b' end)
        return select(2, ta:join()), select(2, tb:join())
    end)
    t.assert_equals({ok, a, b}, {true, 'a', 'b'})
end

g.test_scope_waits_for_its_tasks = function()
    local release = sync.Event()
    local finished = false
    local ok = fiber.scope(function(scope)
        scope:spawn(function()
            release:wait()
            finished = true
        end)
        fiber.spawn(function() release:set() end)
    end)
    t.assert_equals(ok, true)
    t.assert(finished, 'the task finished before the scope returned')
end

g.test_scope_fail_fast = function()
    local err = box.error.new({type = 'MyError', reason = 'boom'})
    local started = sync.Event()
    local sibling
    local ok, got = fiber.scope(function(scope)
        sibling = scope:spawn(blocked(started))
        started:wait()
        scope:spawn(function() error(err) end)
    end)
    t.assert_equals(ok, false)
    t.assert_is(got, err, 'the original error, not the Cancelled of the siblings')
    t.assert_equals(sibling:status(), 'cancelled')
end

g.test_scope_no_fail_fast = function()
    local err = box.error.new({type = 'MyError', reason = 'boom'})
    local release = sync.Event()
    local sibling
    local ok, got = fiber.scope({fail_fast = false}, function(scope)
        sibling = scope:spawn(function() release:wait() return 'done' end)
        scope:spawn(function()
            release:set()
            error(err)
        end)
    end)
    t.assert_equals(ok, false)
    t.assert_is(got, err)
    t.assert_equals(sibling:status(), 'done', 'the sibling was not cancelled')
end

g.test_scope_body_raises = function()
    local err = box.error.new({type = 'MyError', reason = 'body'})
    local started = sync.Event()
    local task
    local ok, thrown = pcall(fiber.scope, function(scope)
        task = scope:spawn(blocked(started))
        started:wait()
        error(err)
    end)
    t.assert_not(ok)
    t.assert_is(thrown, err, 'the same object')
    t.assert_equals(task:status(), 'cancelled', 'cancelled and waited for')
end

g.test_scope_timeout = function()
    local started = sync.Event()
    local ok, err = fiber.scope({timeout = 0.05}, function(scope)
        scope:spawn(blocked(started))
        started:wait()
    end)
    t.assert_equals(ok, nil)
    t.assert(errors.is(err, 'TIMEOUT'))
end

g.test_scope_cancelled_from_outside = function()
    local parent = context.with_cancel(context.background())
    local started = sync.Event()
    local ok, err = fiber.scope({ctx = parent}, function(scope)
        scope:spawn(blocked(started))
        started:wait()
        parent:cancel()
    end)
    t.assert_equals(ok, nil)
    t.assert(errors.is(err, 'Cancelled'))
end

g.test_scope_body_is_not_forced = function()
    local ok, r = fiber.scope({timeout = 0.01}, function()
        builtin.sleep(0.05)
        return 'body finished'
    end)
    t.assert_equals({ok, r}, {true, 'body finished'}, 'a plain sleep in the body is not cut short')
end

g.test_scope_late_spawn = function()
    local saved
    fiber.scope(function(scope) saved = scope end)
    local err = catch(saved.spawn, saved, function() end)
    t.assert_str_contains(err.message, 'the scope is done')
end

g.test_scope_releases_bound_tasks = function()
    local started = sync.Event()
    local bound
    local ok = fiber.scope(function(scope)
        bound = fiber.spawn({ctx = scope:ctx()}, blocked(started))
        started:wait()
    end)
    t.assert_equals(ok, true, 'a bound task is not waited for')
    local ok2, err = bound:join()
    t.assert_equals(ok2, false)
    t.assert(errors.is(err, 'Cancelled'), 'it is cancelled when the scope is done')
end

g.test_scope_caller_cancelled_during_drain = function()
    local started = sync.Event()
    local body_done = sync.Event()
    local task
    local caller = builtin.new(function()
        return fiber.scope(function(scope)
            task = scope:spawn(blocked(started))
            started:wait()
            body_done:set()
        end)
    end)
    caller:set_joinable(true)
    body_done:wait()
    builtin.yield()
    -- The body has returned; the caller waits for the task in the drain.
    caller:cancel()
    local ok, err = caller:join()
    t.assert_not(ok)
    t.assert_equals(err.base_type, 'FiberIsCancelled')
    t.assert_equals((task:join()), false)
    t.assert_equals(task:status(), 'cancelled')
end

g.test_scope_own_task_cancel_is_not_a_failure = function()
    local started = sync.Event()
    local ok, r = fiber.scope(function(scope)
        local task = scope:spawn(blocked(started))
        started:wait()
        task:cancel()
        return 'fine'
    end)
    t.assert_equals({ok, r}, {true, 'fine'})
end

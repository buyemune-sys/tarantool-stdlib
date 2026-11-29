-- std.experimental.xchan across Lua machines: TX and two application
-- threads of one server (doc/design/threads.md, section 5). Barriers are the
-- observed number of parked waiters, not short sleeps.
local t = require('luatest')
local fio = require('fio')
local popen = require('popen')
local server = require('luatest.server')

local g = t.group('xchan_threads')

local root = fio.abspath('.')
local env = {
    LUA_PATH = root .. '/.rocks/share/tarantool/?.lua;' .. root .. '/.rocks/share/tarantool/?/init.lua;;',
    LUA_CPATH = root .. '/.rocks/lib/tarantool/?.so;;',
}

local function workdir(name)
    local dir = fio.pathjoin(root, '_build', 'var', name)
    fio.rmtree(dir)
    fio.mktree(dir)
    return dir
end

g.before_all(function(cg)
    cg.server = server:new({
        alias = 'xchan',
        workdir = workdir('xchan_threads'),
        box_cfg = {app_threads = 2},
        env = env,
    })
    cg.server:start()
    cg.server:exec(function()
        local fiber = require('fiber')
        local native = require('std.internal_xchan')
        local threads = require('threads')
        -- Run a chunk in a background fiber of an application thread.
        threads.eval('app', [[
            local fiber = require('fiber')
            require('threads').export('spawn', function(code, ...)
                fiber.create(assert(loadstring(code)), ...)
                return true
            end)
        ]])
        rawset(_G, 'spawn_in', function(thread, code, ...)
            threads.call('app', 'spawn', {code, ...}, {target = thread})
        end)
        -- Wait until `n` operations are parked on channel `name`.
        rawset(_G, 'wait_parked', function(name, size, n)
            local h = native.open(name, size, 1024 * 1024, 16 * 1024 * 1024)
            local deadline = fiber.clock() + 5
            while select(5, native.state(h)) < n do
                if fiber.clock() > deadline then
                    native.release(h)
                    error(('%s: %d waiters expected'):format(name, n))
                end
                fiber.sleep(0.001)
            end
            native.release(h)
        end)
    end)
end)

g.after_all(function(cg)
    cg.server:drop()
end)

-- The chunk every thread runs: get once and report what came.
local GETTER = [[
    local name, size = ...
    local xchan = require('std.experimental.xchan')
    local errors = require('std.errors')
    local ch = xchan.open(name, {size = size})
    local res = xchan.open(name .. '_res', {size = 16})
    local ok, v = ch:get({timeout = 5})
    res:put({ok == nil and box.NULL or ok, ok == nil and errors.kind(v) or v,
             require('threads').info().thread_id})
]]

local PUTTER = [[
    local name, size = ...
    local xchan = require('std.experimental.xchan')
    local errors = require('std.errors')
    local ch = xchan.open(name, {size = size})
    local res = xchan.open(name .. '_res', {size = 16})
    local id = require('threads').info().thread_id
    local ok, err = ch:put('t' .. id, {timeout = 5})
    res:put({ok == nil and box.NULL or ok, ok == nil and errors.kind(err) or box.NULL, id})
]]

g.test_two_waiters_in_two_cords = function(cg)
    -- Two items before the first waiter resumes: a woken waiter must not
    -- consume the signal, or the second one would never wake.
    local got = cg.server:exec(function(getter)
        local xchan = require('std.experimental.xchan')
        local ch = xchan.open('two', {size = 8})
        local res = xchan.open('two_res', {size = 16})
        _G.spawn_in(1, getter, 'two', 8)
        _G.spawn_in(2, getter, 'two', 8)
        _G.wait_parked('two', 8, 2)
        ch:put('a')
        ch:put('b')
        local got = {}
        for i = 1, 2 do
            local _, r = res:get({timeout = 3})
            got[i] = r
        end
        return got
    end, {GETTER})
    t.assert_equals(#got, 2)
    t.assert_items_equals({got[1][2], got[2][2]}, {'a', 'b'})
    t.assert_items_equals({got[1][3], got[2][3]}, {1, 2})
end

g.test_put_between_check_and_park = function(cg)
    -- Signals are raised only while someone waits. A put that lands after a
    -- waiter saw the channel empty but before it registered must still be
    -- seen: the wait checks again under the mutex before it parks.
    local r = cg.server:exec(function()
        local clock = require('clock')
        local native = require('std.internal_xchan')
        local threads = require('threads')
        local h = native.open('window', 4, 1024 * 1024, 16 * 1024 * 1024)
        local before = native.get_try(h)
        threads.eval('app', [[
            require('std.experimental.xchan').open('window', {size = 4}):put('in the window')
        ]], {}, {target = 1})
        local start = clock.monotonic()
        local events = native.wait(h, true, 2)
        local elapsed = clock.monotonic() - start
        local s, _, data = native.get_try(h)
        native.release(h)
        return {before, events, elapsed, s, data}
    end)
    t.assert_equals(r[1], 'empty')
    t.assert_not_equals(r[2], 0, 'the wait sees the put at once')
    t.assert(r[3] < 0.5, ('the wait took %.3f s'):format(r[3]))
    t.assert_equals(r[4], 'ok')
    t.assert_equals(r[5], 'in the window')
end

g.test_full_channel_two_puts = function(cg)
    local r = cg.server:exec(function(putter)
        local xchan = require('std.experimental.xchan')
        local ch = xchan.open('full', {size = 1})
        local res = xchan.open('full_res', {size = 16})
        ch:put('p0')
        _G.spawn_in(1, putter, 'full', 1)
        _G.spawn_in(2, putter, 'full', 1)
        _G.wait_parked('full', 1, 2)
        local items = {}
        for i = 1, 3 do
            local _, v = ch:get({timeout = 3})
            items[i] = v
        end
        local oks = {}
        for i = 1, 2 do
            local _, v = res:get({timeout = 3})
            oks[i] = v[1]
        end
        return {items, oks}
    end, {PUTTER})
    t.assert_items_equals(r[1], {'p0', 't1', 't2'})
    t.assert_equals(r[2], {true, true})
end

g.test_close_on_empty_and_full = function(cg)
    local r = cg.server:exec(function(getter, putter)
        local xchan = require('std.experimental.xchan')
        local empty = xchan.open('ce', {size = 4})
        local res = xchan.open('ce_res', {size = 16})
        _G.spawn_in(1, getter, 'ce', 4)
        _G.spawn_in(2, getter, 'ce', 4)
        _G.wait_parked('ce', 4, 2)
        empty:close()
        local gets = {}
        for i = 1, 2 do
            local _, v = res:get({timeout = 3})
            gets[i] = v[1]
        end

        local full = xchan.open('cf', {size = 1})
        local fres = xchan.open('cf_res', {size = 16})
        full:put('kept')
        _G.spawn_in(1, putter, 'cf', 1)
        _G.spawn_in(2, putter, 'cf', 1)
        _G.wait_parked('cf', 1, 2)
        full:close()
        local puts = {}
        for i = 1, 2 do
            local _, v = fres:get({timeout = 3})
            puts[i] = v[2]
        end
        return {gets, puts, {full:get()}, {full:get()}}
    end, {GETTER, PUTTER})
    t.assert_equals(r[1], {false, false}, 'waiting gets in both cords see the close')
    t.assert_equals(r[2], {'Closed', 'Closed'}, 'waiting puts in both cords see the close')
    t.assert_equals(r[3], {true, 'kept'})
    t.assert_equals(r[4], {false})
end

g.test_context_deadline_in_a_thread = function(cg)
    local r = cg.server:exec(function()
        local threads = require('threads')
        return threads.eval('app', [[
            local context = require('std.context')
            local errors = require('std.errors')
            local xchan = require('std.experimental.xchan')
            local ch = xchan.open('ctx', {size = 4})
            local ctx = context.with_timeout(context.background(), 0.05)
            local ok, err = ch:get({ctx = ctx})
            return ok == nil, errors.kind(err)
        ]], {}, {target = 1})
    end)
    t.assert_equals(r, {{true, 'TIMEOUT'}})
end

g.test_reopen_and_late_close_across_cords = function(cg)
    local r = cg.server:exec(function()
        local threads = require('threads')
        local xchan = require('std.experimental.xchan')
        threads.eval('app', [[
            rawset(_G, 'old_gen', require('std.experimental.xchan').open('gen'))
        ]], {}, {target = 1})
        local mine = xchan.open('gen')
        local old_generation = mine:generation()
        mine:close()
        local new = xchan.open('gen')
        threads.eval('app', [[ _G.old_gen:close() ]], {}, {target = 1})
        new:put('n')
        return {old_generation, new:generation(), new:is_closed(), {new:get({timeout = 1})}}
    end)
    t.assert_not_equals(r[1], r[2])
    t.assert_equals(r[3], false, 'a late close of the old handle in another cord')
    t.assert_equals(r[4], {true, 'n'})
end

g.test_gc_in_a_thread_does_not_close = function(cg)
    local r = cg.server:exec(function()
        local threads = require('threads')
        local xchan = require('std.experimental.xchan')
        local ch = xchan.open('gcx')
        ch:put('stays')
        threads.eval('app', [[
            local h = require('std.experimental.xchan').open('gcx')
            h = nil
            collectgarbage('collect')
            collectgarbage('collect')
            require('std.internal_xchan').drain()
        ]], {}, {target = 2})
        return {ch:is_closed(), {ch:get({timeout = 1})}}
    end)
    t.assert_equals(r, {false, {true, 'stays'}})
end

g.test_stress_from_several_cords = function(cg)
    local PER, PRODUCERS_PER_VM, CONSUMERS_PER_VM = 300, 2, 2
    local r = cg.server:exec(function(per, np, nc)
        local fiber = require('fiber')
        local xchan = require('std.experimental.xchan')
        local SIZE = 16
        local produce = [[
            local base, per, size = ...
            local xchan = require('std.experimental.xchan')
            local ch = xchan.open('stress', {size = size})
            local done = xchan.open('stress_done', {size = 64})
            for i = 1, per do
                assert(ch:put(base + i, {timeout = 10}))
            end
            done:put(base)
        ]]
        local consume = [[
            local size = ...
            local xchan = require('std.experimental.xchan')
            local ch = xchan.open('stress', {size = size})
            local sums = xchan.open('stress_sums', {size = 64})
            local n, sum = 0, 0
            while true do
                local ok, v = ch:get({timeout = 10})
                if ok ~= true then
                    break
                end
                n, sum = n + 1, sum + v
            end
            sums:put({n, sum})
        ]]
        local ch = xchan.open('stress', {size = SIZE})
        local done = xchan.open('stress_done', {size = 64})
        local sums = xchan.open('stress_sums', {size = 64})
        local bases, k = {}, 0
        for vm = 0, 2 do
            for _ = 1, nc do
                if vm == 0 then
                    fiber.create(assert(loadstring(consume)), SIZE)
                else
                    _G.spawn_in(vm, consume, SIZE)
                end
            end
            for _ = 1, np do
                k = k + 1
                local base = k * 1000000
                bases[#bases + 1] = base
                if vm == 0 then
                    fiber.create(assert(loadstring(produce)), base, per, SIZE)
                else
                    _G.spawn_in(vm, produce, base, per, SIZE)
                end
            end
        end
        for _ = 1, #bases do
            assert(done:get({timeout = 30}))
        end
        ch:close()
        local n, sum = 0, 0
        for _ = 1, 3 * nc do
            local _, s = sums:get({timeout = 30})
            n, sum = n + s[1], sum + s[2]
        end
        local expected = 0
        for _, base in ipairs(bases) do
            expected = expected + per * base + per * (per + 1) / 2
        end
        return {n, sum, #bases * per, expected}
    end, {PER, PRODUCERS_PER_VM, CONSUMERS_PER_VM})
    t.assert_equals(r[1], r[3], 'every message arrived once')
    t.assert_equals(r[2], r[4])
end

g.test_shutdown_with_parked_waiters = function()
    -- A separate process under an external watchdog: os.exit with gets
    -- parked in TX and in both application threads must not hang.
    local dir = workdir('xchan_shutdown')
    local script = fio.pathjoin(dir, 'shutdown.lua')
    local f = fio.open(script, {'O_CREAT', 'O_WRONLY', 'O_TRUNC'}, tonumber('644', 8))
    f:write(([[
        box.cfg{app_threads = 2, work_dir = %q, log = %q}
        local fiber = require('fiber')
        local threads = require('threads')
        local xchan = require('std.experimental.xchan')
        local ch = xchan.open('down')
        fiber.create(function() ch:get({timeout = 100}) end)
        threads.eval('app', [=[
            require('fiber').create(function()
                require('std.experimental.xchan').open('down'):get({timeout = 100})
            end)
        ]=])
        fiber.sleep(0.1)
        print('parked')
        os.exit(0)
    ]]):format(dir, fio.pathjoin(dir, 'shutdown.log')))
    f:close()
    local penv = {}
    for k, v in pairs(env) do
        penv[k] = v
    end
    penv.PATH = os.getenv('PATH')
    local p = popen.new({arg[-1], script}, {stdout = popen.opts.PIPE, env = penv})
    local ok, out = pcall(p.read, p, {timeout = 15})
    local status = p:wait({timeout = 15})
    if status == nil or status.state ~= 'exited' then
        p:kill()
        p:wait()
        t.fail('the process did not exit: ' .. tostring(out))
    end
    p:close()
    t.assert(ok)
    t.assert_str_contains(out, 'parked')
    t.assert_equals(status.exit_code, 0)
end

-- std.threads: calls between application threads (doc/design/threads.md).
--
-- A separate server process with application threads: the test runner itself
-- stays without box.cfg (Y7). STD_TEST_APP_THREADS sets how many threads the
-- server has (2 by default, 0 for the case without groups). Assertions run
-- inside the server: nil versus box.NULL does not survive the way back.

local fio = require('fio')
local t = require('luatest')
local server = require('luatest.server')

local g = t.group('threads')

local ROOT = fio.abspath(fio.dirname(debug.sourcefile and debug.sourcefile() or arg[0]) .. '/..')
local APP_THREADS = tonumber(os.getenv('STD_TEST_APP_THREADS') or '2')

local function lua_path()
    local share = ROOT .. '/.rocks/share/tarantool'
    return table.concat({
        share .. '/?.lua', share .. '/?/init.lua',
        ROOT .. '/test/threads/?.lua', '',
    }, ';') .. ';'
end

local function has_threads()
    return package.loaded['threads'] ~= nil or pcall(require, 'experimental.threads')
end

-- The server runs from a config file: on 3.7 and 3.8 thread groups come
-- only from threads.groups of the config, box.cfg{app_threads} does not make
-- them.
local function write_config(dir)
    local yaml = require('yaml')
    local sock = fio.pathjoin(dir, 'threads.sock')
    local cfg = {
        credentials = {users = {admin = {password = 'secret'}}},
        iproto = {listen = {{uri = 'unix/:' .. sock}}},
        groups = {g = {replicasets = {r = {instances = {threads = {}}}}}},
        -- Fresh data every run: a snapshot left by another Tarantool version
        -- would be recovered otherwise. The working directory stays luatest's.
        snapshot = {dir = fio.pathjoin(dir, 'data')},
        wal = {dir = fio.pathjoin(dir, 'data')},
        vinyl = {dir = fio.pathjoin(dir, 'data')},
        console = {socket = fio.pathjoin(dir, 'console.sock')},
        process = {pid_file = fio.pathjoin(dir, 'threads.pid')},
    }
    if APP_THREADS > 0 then
        cfg.threads = {groups = {{name = 'app', size = APP_THREADS}}}
    end
    local path = fio.pathjoin(dir, 'config.yaml')
    local fh = assert(fio.open(path, {'O_CREAT', 'O_WRONLY', 'O_TRUNC'}, tonumber('644', 8)))
    fh:write(yaml.encode(cfg))
    fh:close()
    return path, 'unix/:' .. sock
end

-- Tarantool 3.9 sometimes never finishes starting an instance with
-- application threads from a config: TX blocks in a read of a unix socket
-- (/proc/<pid>/task/<tx>/wchan is unix_stream_data_wait) with both app
-- threads idle, and does not even take SIGTERM. Not this library's code:
-- it happens before anything is loaded. So the server is started with a
-- bounded wait, killed and started again if it hangs.
local READY = "return require('config'):info().status == 'ready' or " ..
    "require('config'):info().status == 'check_warnings'"

local function start_server(cg)
    local clock = require('clock')
    local fiber = require('fiber')
    local log = require('luatest.log')
    for attempt = 1, 3 do
        local dir = fio.pathjoin(server.vardir, ('thr-%08x'):format(math.random(0, 0x7fffffff)))
        fio.mktree(dir)
        local config_file, uri = write_config(dir)
        local s = server:new({
            alias = 'threads',
            config_file = config_file,
            net_box_uri = uri,
            net_box_credentials = {user = 'admin', password = 'secret'},
            env = {LUA_PATH = lua_path()},
        })
        s:start({wait_until_ready = false})
        local deadline = clock.time() + 20
        while clock.time() < deadline do
            local ok, ready = pcall(function()
                s:connect_net_box()
                return s.net_box:eval(READY)
            end)
            if ok and ready then
                cg.dir = dir
                return s
            end
            fiber.sleep(0.1)
        end
        log.warn('threads server did not start (attempt %d), killing it', attempt)
        s.process:kill('KILL')
        fiber.sleep(0.2)
        fio.rmtree(dir)
    end
    error('the threads server did not start in three attempts')
end

g.before_all(function(cg)
    t.skip_if(not has_threads(), 'no application threads before Tarantool 3.7')
    cg.server = start_server(cg)
    cg.server:exec(function(app_threads)
        local builtin = package.loaded['threads'] or require('experimental.threads')
        local sync = require('std.sync')
        rawset(_G, 'MARKS', {})
        rawset(_G, 'mark_event', function(tag)
            local ev = MARKS[tag]
            if ev == nil then
                ev = sync.Event()
                MARKS[tag] = ev
            end
            return ev
        end)
        builtin.export('test.mark', function(tag)
            mark_event(tag):set()
        end)
        local threads = require('std.threads')
        require('std_test_worker')  -- the handlers in TX too
        if app_threads > 0 then
            assert(threads.install('app', 'std_test_worker'))
        end
    end, {APP_THREADS})
    cg.numeric = cg.server:exec(function()
        local builtin = package.loaded['threads'] or require('experimental.threads')
        return require('std.internal.rpc').numeric_targets(builtin)
    end)
end)

g.after_all(function(cg)
    if cg.server ~= nil then
        cg.server:drop()
    end
    if cg.dir ~= nil then
        fio.rmtree(cg.dir)
    end
end)

local function skip_without_app(cg)
    t.skip_if(APP_THREADS == 0, 'no app thread group')
    return cg
end

local function skip_without_numeric(cg)
    skip_without_app(cg)
    t.skip_if(not cg.numeric, 'thread numbers as targets need Tarantool 3.8')
end

g.test_groups = function(cg)
    cg.server:exec(function(app_threads)
        local errors = require('std.errors')
        local threads = require('std.threads')
        local groups, groups_err = threads.groups()
        if groups == nil then
            -- 3.7, 3.8 without threads.groups: the module is not configured.
            t.assert_equals(app_threads, 0)
            t.assert(errors.is(groups_err, 'THREADS_NOT_CONFIGURED'))
            local ok, err = threads.call('tx', 'echo', {1})
            t.assert_equals(ok, false)
            t.assert(errors.is(err, 'THREADS_NOT_CONFIGURED'))
            return
        end
        t.assert_equals(groups[1], {name = 'tx', size = 1})
        if app_threads > 0 then
            t.assert_equals(groups[2], {name = 'app', size = app_threads})
        else
            t.assert_equals(#groups, 1)
            local ok, err = threads.call('app', 'echo', {1})
            t.assert_equals(ok, false)
            t.assert(errors.is(err, 'NO_SUCH_THREAD_GROUP'))
        end
        -- TX is a group of its own and works without app threads.
        local ok, v = threads.call('tx', 'echo', {'from tx'})
        t.assert_equals({ok, v}, {true, 'from tx'})
    end, {APP_THREADS})
end

g.test_arity_is_kept = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local threads = require('std.threads')
        local function count(...)
            return select('#', ...), {...}
        end
        local n, r = count(threads.call('app', 'nothing', {}))
        t.assert_equals(n, 1, 'zero results')
        t.assert_equals(r[1], true)

        n, r = count(threads.call('app', 'one_nil', {}))
        t.assert_equals(n, 2, 'one nil')
        t.assert_equals(type(r[2]), 'nil')

        n, r = count(threads.call('app', 'mixed', {}))
        t.assert_equals(n, 5, 'false, nil, box.NULL, nil')
        t.assert_equals(r[2], false)
        t.assert_equals(type(r[3]), 'nil')
        t.assert_equals(type(r[4]), 'cdata', 'box.NULL stays box.NULL')
        t.assert_equals(type(r[5]), 'nil')

        n, r = count(threads.call('app', 'echo', {n = 4, 1, nil, box.NULL, nil}))
        t.assert_equals(n, 5, 'arguments keep their number too')
        t.assert_equals(r[2], 1)
        t.assert_equals(type(r[3]), 'nil')
        t.assert_equals(type(r[4]), 'cdata')
        t.assert_equals(type(r[5]), 'nil')
    end)
end

g.test_errors_keep_kind = function(cg)
    skip_without_app(cg)
    cg.server:exec(function(numeric)
        local errors = require('std.errors')
        local threads = require('std.threads')
        local ok, err = threads.call('app', 'boom', {})
        t.assert_equals(ok, false)
        t.assert(errors.is(err, 'Busy'))
        t.assert_equals(err.retry_after, 3)
        ok, err = threads.call('app', 'boom_str', {})
        t.assert_equals(ok, false)
        t.assert(errors.is(err, 'LuajitError'))
        t.assert_equals(err.message, 'plain')
        ok, err = threads.call('app', 'no_such_handler', {})
        t.assert_equals(ok, false)
        t.assert(errors.is(err, 'NO_SUCH_FUNCTION'))
        if numeric then
            ok, err = threads.call('app', 'echo', {}, {target = 99})
            t.assert_equals(ok, false)
            t.assert(errors.is(err, 'NO_SUCH_THREAD'))
        else
            local ok2, err2 = pcall(threads.call, 'app', 'echo', {}, {target = 1})
            t.assert_not(ok2)
            t.assert_str_contains(err2.message, 'needs Tarantool 3.8')
        end
    end, {cg.numeric})
end

g.test_deadline_travels = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local clock = require('clock')
        local context = require('std.context')
        local threads = require('std.threads')
        local before = clock.monotonic()
        local ok, d = threads.call('app', 'deadline', {}, {timeout = 10})
        t.assert(ok)
        t.assert_almost_equals(d, before + 10, 0.5, 'opts.timeout alone gives the handler a deadline')
        local ctx = context.with_timeout(context.background(), 2)
        ok, d = threads.call('app', 'deadline', {}, {ctx = ctx, timeout = 10})
        t.assert(ok)
        t.assert_equals(d, ctx:deadline(), 'the earlier of the two')
        ok, d = threads.call('app', 'deadline', {})
        t.assert(ok)
        t.assert_equals(d, nil, 'no deadline')
    end)
end

g.test_timeout_cancels_the_handler = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local errors = require('std.errors')
        local threads = require('std.threads')
        local ok, err = threads.call('app', 'hang', {'timeout'}, {timeout = 0.2})
        t.assert_equals(ok, nil)
        t.assert(errors.is(err, 'TIMEOUT'))
        t.assert(mark_event('timeout:started'):wait({timeout = 5}))
        t.assert(mark_event('timeout:cancelled'):wait({timeout = 5}), 'the handler fiber was cancelled')
        -- The deadline is one: whether the thread or this wait sees it first,
        -- the outcome is the TIMEOUT of the wait.
        for _ = 1, 30 do
            local ok2, err2 = threads.call('app', 'sleep_long', {}, {timeout = 0.02})
            t.assert_equals(ok2, nil)
            t.assert(errors.is(err2, 'TIMEOUT'), tostring(err2))
        end
    end)
end

g.test_cancel_during_the_handler = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local context = require('std.context')
        local errors = require('std.errors')
        local sfiber = require('std.fiber')
        local threads = require('std.threads')
        local ctx = context.with_cancel(context.background())
        local task = sfiber.spawn(function()
            return threads.call('app', 'hang', {'during'}, {ctx = ctx})
        end)
        t.assert(mark_event('during:started'):wait({timeout = 5}))
        ctx:cancel()
        local joined, ok, err = task:join({timeout = 5})
        t.assert_equals(joined, true)
        t.assert_equals(ok, nil)
        t.assert(errors.is(err, 'Cancelled'))
        t.assert(mark_event('during:cancelled'):wait({timeout = 5}))
    end)
end

g.test_cancel_before_registration = function(cg)
    skip_without_numeric(cg)
    cg.server:exec(function()
        local errors = require('std.errors')
        local rpc = require('std.internal.rpc')
        local uuid = require('uuid')
        local builtin = package.loaded['threads'] or require('experimental.threads')
        local id = uuid.str()
        local function receiver()
            return builtin.eval('app', "return require('std.internal.rpc').receiver_state()",
                                {}, {target = 1})[1][1]
        end
        local tombs = receiver().tombstones
        rpc.send_cancel(builtin, 'app', 1, id, nil)
        local deadline = require('clock').monotonic() + 5
        while receiver().tombstones == tombs and require('clock').monotonic() < deadline do
            require('fiber').sleep(0.01)
        end
        t.assert_equals(receiver().tombstones, tombs + 1, 'the cancellation left a tombstone')
        local _, before = require('std.threads').call('app', 'calls', {}, {target = 1})
        local task = rpc.start(builtin, 'app', 1, 'echo', {id = id}, rpc.pack_values(1, {'x'}))
        local joined, inner_ok, res = task:join({timeout = 5})
        t.assert(joined)
        t.assert(inner_ok)
        local env = res[1][1]
        t.assert_equals(env.ok, false)
        t.assert(errors.is(env.err, 'Cancelled'))
        local _, after = require('std.threads').call('app', 'calls', {}, {target = 1})
        t.assert_equals(after, before, 'the handler did not run')
    end)
end

g.test_expired_before_start = function(cg)
    skip_without_numeric(cg)
    cg.server:exec(function()
        local clock = require('clock')
        local errors = require('std.errors')
        local rpc = require('std.internal.rpc')
        local uuid = require('uuid')
        local builtin = package.loaded['threads'] or require('experimental.threads')
        local _, before = require('std.threads').call('app', 'calls', {}, {target = 1})
        local env = {id = uuid.str(), deadline = clock.monotonic() - 1}
        local task = rpc.start(builtin, 'app', 1, 'echo', env, rpc.pack_values(1, {'x'}))
        local joined, inner_ok, res = task:join({timeout = 5})
        t.assert(joined and inner_ok)
        local reply = res[1][1]
        t.assert_equals(reply.ok, false)
        t.assert_equals(reply.expired, true, 'the thread marks a call past its deadline')
        t.assert(errors.is(reply.err, 'TIMEOUT'))
        local _, after = require('std.threads').call('app', 'calls', {}, {target = 1})
        t.assert_equals(after, before, 'the handler did not run')
    end)
end

g.test_cancel_after_reply_is_harmless = function(cg)
    skip_without_numeric(cg)
    cg.server:exec(function()
        local rpc = require('std.internal.rpc')
        local uuid = require('uuid')
        local builtin = package.loaded['threads'] or require('experimental.threads')
        local threads = require('std.threads')
        local id = uuid.str()
        local task = rpc.start(builtin, 'app', 2, 'echo', {id = id}, rpc.pack_values(1, {'once'}))
        local joined, inner_ok, res = task:join({timeout = 5})
        t.assert(joined and inner_ok and res[1][1].ok)
        rpc.send_cancel(builtin, 'app', 2, id, nil)
        rpc.send_cancel(builtin, 'app', 2, id, nil)
        local ok, v = threads.call('app', 'echo', {'next'}, {target = 2, timeout = 5})
        t.assert_equals({ok, v}, {true, 'next'}, 'a late cancellation touches nothing else')
    end)
end

g.test_late_reply_and_in_flight = function(cg)
    skip_without_numeric(cg)
    cg.server:exec(function()
        local errors = require('std.errors')
        local rpc = require('std.internal.rpc')
        local threads = require('std.threads')
        local fiber = require('fiber')
        local ok, err = threads.call('app', 'busy', {0.5}, {target = 1, timeout = 0.05})
        t.assert_equals(ok, nil)
        t.assert(errors.is(err, 'TIMEOUT'))
        t.assert_equals(rpc.in_flight('app', 1), 1, 'the work goes on: still in flight')
        local ok2, who = threads.call('app', 'whoami', {}, {target = 'least_busy', timeout = 5})
        t.assert_equals({ok2, who}, {true, 2}, 'least_busy avoids the busy thread')
        -- A new request to the busy thread gets its own reply, not the late one.
        local ok3, v = threads.call('app', 'echo', {'mine'}, {target = 1, timeout = 5})
        t.assert_equals({ok3, v}, {true, 'mine'})
        local deadline = require('clock').monotonic() + 5
        while rpc.in_flight('app', 1) > 0 and require('clock').monotonic() < deadline do
            fiber.sleep(0.01)
        end
        t.assert_equals(rpc.in_flight('app', 1), 0, 'the late reply ends it')
    end)
end

g.test_call_all_keeps_partial_results = function(cg)
    skip_without_app(cg)
    cg.server:exec(function(numeric)
        local errors = require('std.errors')
        local threads = require('std.threads')
        local results = threads.call_all('app', 'per_thread', {0.5}, {timeout = 0.2})
        t.assert_equals(#results, 2)
        t.assert_equals(results[2].thread, 2)
        t.assert_equals(results[2].ok, nil)
        t.assert(errors.is(results[2].err, 'TIMEOUT'))
        t.assert_equals(results[1].thread, 1)
        if numeric then
            t.assert_equals(results[1].ok, true, 'a finished entry keeps its result')
            t.assert_equals(results[1].values, {n = 1, 1})
        else
            -- 3.7: one built-in call for all threads. Its entries are kept if
            -- the slow thread enforces the deadline first and the call ends
            -- before this wait; if this wait ends first, there are none.
            if results[1].ok == true then
                t.assert_equals(results[1].values, {n = 1, 1})
            else
                t.assert_equals(results[1].ok, nil)
                t.assert(errors.is(results[1].err, 'TIMEOUT'))
            end
        end
        local fast = threads.call_all('app', 'whoami', {}, {timeout = 5})
        t.assert_equals(fast[1].values, {n = 1, 1})
        t.assert_equals(fast[2].values, {n = 1, 2})
        local all = threads.call_all('app', 'boom', {})
        for i = 1, 2 do
            t.assert_equals(all[i].ok, false)
            t.assert(errors.is(all[i].err, 'Busy'), 'no error of any thread is lost')
        end
        local ok, err = pcall(threads.call_all, 'nogroup', 'echo', {})
        t.assert_not(ok)
        t.assert_equals(err.base_type, 'IllegalParams')
    end, {cg.numeric})
end

g.test_refuses_objects_of_this_thread = function(cg)
    cg.server:exec(function()
        local context = require('std.context')
        local sync = require('std.sync')
        local threads = require('std.threads')
        local cases = {
            {context.background()},
            {{nested = {sync.Event()}}},
            {function() end},
        }
        for _, a in ipairs(cases) do
            local ok, err = pcall(threads.call, 'tx', 'echo', a)
            t.assert_not(ok)
            t.assert_equals(err.base_type, 'IllegalParams')
            t.assert_str_contains(err.message, 'another thread')
        end
    end)
end

g.test_misuse = function(cg)
    cg.server:exec(function()
        local threads = require('std.threads')
        local function misuse(fn, ...)
            local ok, err = pcall(fn, ...)
            t.assert_not(ok)
            t.assert_equals(err.base_type, 'IllegalParams')
            return err
        end
        misuse(threads.call, 1, 'echo')
        misuse(threads.call, 'tx', 'echo', 'not a table')
        misuse(threads.call, 'tx', 'echo', {}, {target = 0})
        misuse(threads.call, 'tx', 'echo', {}, {target = 'all'})
        misuse(threads.call, 'tx', 'echo', {}, {timout = 1})
        misuse(threads.export, 'x', 42)
        misuse(threads.export, '', function() end)
    end)
end

-- S4: a reload of std.threads and of a module that exports again. The
-- built-in export cannot replace a function; ours can.
g.test_reload_exports_again = function(cg)
    cg.server:exec(function()
        for name in pairs(package.loaded) do
            if name == 'std.threads' or name == 'std.internal.rpc' then
                package.loaded[name] = nil
            end
        end
        local threads = require('std.threads')
        threads.export('echo', function(_, x)
            return 'reloaded ' .. tostring(x)
        end)
        local ok, v = threads.call('tx', 'echo', {1})
        if ok == false and require('std.errors').is(v, 'THREADS_NOT_CONFIGURED') then
            return
        end
        t.assert_equals({ok, v}, {true, 'reloaded 1'})
        -- Back to the worker's echo for the other tests.
        package.loaded['std_test_worker'] = nil
        require('std_test_worker')
        t.assert_equals({threads.call('tx', 'echo', {2})}, {true, 2})
    end)
end

g.test_install_is_idempotent = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local threads = require('std.threads')
        t.assert_equals({threads.install('app', 'std_test_worker')}, {true})
        local ok, err = threads.install('app', 'no_such_module_here')
        t.assert_equals(ok, nil)
        t.assert_str_contains(err.message, 'no_such_module_here')
    end)
end

-- T7: the key scenarios of the pure modules inside an application thread.
g.test_pure_modules_in_an_app_thread = function(cg)
    skip_without_app(cg)
    cg.server:exec(function()
        local builtin = package.loaded['threads'] or require('experimental.threads')
        local r = builtin.eval('app', [[
            local errors = require('std.errors')
            local context = require('std.context')
            local sync = require('std.sync')
            local sfiber = require('std.fiber')
            local fiber = require('fiber')
            assert(box.space == nil)
            local timeout = box.error.new({code = box.error.TIMEOUT, reason = 'x'})
            assert(errors.is(timeout, 'TIMEOUT') and errors.is_timeout(timeout))
            assert(errors.kind(box.error.new({type = 'Mine', reason = 'x'})) == 'Mine')
            local ctx = context.with_timeout(context.background(), 0)
            assert(errors.is(ctx:err(), 'TIMEOUT'))
            local K = context.Key('k')
            assert(context.with_value(context.background(), K, 1):value(K) == 1)
            local ev = sync.Event()
            local ok, err = ev:wait({timeout = 0.01})
            assert(ok == nil and errors.is(err, 'TIMEOUT'))
            fiber.new(function() ev:set() end)
            assert(ev:wait({timeout = 5}) == true)
            local ok2, a, b = sfiber.scope(function(scope)
                local ta = scope:spawn(function() return 'a' end)
                local tb = scope:spawn(function() return 'b' end)
                local _, va = ta:join()
                local _, vb = tb:join()
                return va, vb
            end)
            assert(ok2 == true and a == 'a' and b == 'b')
            local _, cancelled = sfiber.scope({timeout = 0.05}, function(scope)
                scope:spawn(function() fiber.sleep(10) end)
            end)
            assert(errors.is(cancelled, 'TIMEOUT'))
            return true
        ]], {}, {target = 'any'})
        t.assert_equals(r, {{true}})
    end)
end

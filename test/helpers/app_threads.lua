-- A server with application threads for the tests (CONVENTIONS.md, T7).
--
-- Not a test file: luatest loads only *_test.lua. Shared by
-- test/threads_test.lua and test/xchan_threads_test.lua.
--
-- The server runs from a config file: on 3.7 and 3.8 thread groups come only
-- from threads.groups of the config, box.cfg{app_threads} does not make them.
-- The built-in module is `threads` from 3.9 and `experimental.threads`
-- before; the old name still works on 3.9, so code inside the server and its
-- threads takes it with BUILTIN below.

local fio = require('fio')
local server = require('luatest.server')

local M = {}

local ROOT = fio.abspath(fio.dirname(debug.sourcefile and debug.sourcefile() or arg[0]) .. '/../..')
M.ROOT = ROOT

-- How many application threads the threads tests want: 2 by default, 0 for
-- the case without groups.
M.APP_THREADS = tonumber(os.getenv('STD_TEST_APP_THREADS') or '2')

-- The expression that gives the built-in threads module anywhere.
M.BUILTIN = "package.loaded['threads'] or require('experimental.threads')"

--- Whether this Tarantool has application threads (3.7+).
function M.has_threads()
    return package.loaded['threads'] ~= nil or pcall(require, 'experimental.threads')
end

--- LUA_PATH for the server: the package's .rocks, plus `dirs`. No
--- LUA_CPATH: with it set, a server started from a config does not answer
--- (seen on 3.9); the native modules are found in .rocks by the search from
--- the working directory, which is inside the project.
function M.env(dirs)
    local share = ROOT .. '/.rocks/share/tarantool'
    local path = {share .. '/?.lua', share .. '/?/init.lua'}
    for _, dir in ipairs(dirs or {}) do
        path[#path + 1] = dir .. '/?.lua'
    end
    path[#path + 1] = ''
    return {
        LUA_PATH = table.concat(path, ';') .. ';',
    }
end

--- Write the config of instance `name` (luatest names it by the alias) with
--- `app_threads` threads in group `app` into `dir`, and an app file if
--- given. Returns the config path and the listen URI.
function M.write_config(dir, name, app_threads, app_file)
    local yaml = require('yaml')
    local sock = fio.pathjoin(dir, 'threads.sock')
    local cfg = {
        credentials = {users = {admin = {password = 'secret'}}},
        iproto = {listen = {{uri = 'unix/:' .. sock}}},
        groups = {g = {replicasets = {r = {instances = {[name] = {}}}}}},
        -- Fresh data every run: a snapshot left by another Tarantool version
        -- would be recovered otherwise. The working directory stays luatest's.
        snapshot = {dir = fio.pathjoin(dir, 'data')},
        wal = {dir = fio.pathjoin(dir, 'data')},
        vinyl = {dir = fio.pathjoin(dir, 'data')},
        console = {socket = fio.pathjoin(dir, 'console.sock')},
        process = {pid_file = fio.pathjoin(dir, 'threads.pid')},
    }
    if app_threads > 0 then
        cfg.threads = {groups = {{name = 'app', size = app_threads}}}
    end
    if app_file ~= nil then
        cfg.app = {file = app_file}
    end
    local path = fio.pathjoin(dir, 'config.yaml')
    local fh = assert(fio.open(path, {'O_CREAT', 'O_WRONLY', 'O_TRUNC'}, tonumber('644', 8)))
    fh:write(yaml.encode(cfg))
    fh:close()
    return path, 'unix/:' .. sock
end

--- A fresh directory under luatest's VARDIR. math.random is not seeded in
--- the runner, so the name takes the monotonic clock in nanoseconds, and a
--- leftover of the same name is removed first.
function M.fresh_dir(prefix)
    local clock = require('clock')
    local name = ('%s-%s'):format(prefix, (tostring(clock.monotonic64()):gsub('U?LL$', '')))
    local dir = fio.pathjoin(server.vardir, name)
    if fio.path.exists(dir) then
        fio.rmtree(dir)
    end
    fio.mktree(dir)
    return dir
end

-- Tarantool 3.9 sometimes never finishes starting an instance with
-- application threads from a config: TX blocks in a read of a unix socket
-- (/proc/<pid>/task/<tx>/wchan is unix_stream_data_wait) with both app
-- threads idle, and does not even take SIGTERM. Not this library's code:
-- it happens before anything is loaded. So the server is started with a
-- bounded wait, killed and started again if it hangs.
local READY = "return require('config'):info().status == 'ready' or " ..
    "require('config'):info().status == 'check_warnings'"

--- Start a server with application threads. opts: alias, app_threads,
--- lua_dirs (more directories for LUA_PATH). Returns the server and its
--- directory, which the caller removes with stop().
function M.start(opts)
    local clock = require('clock')
    local fiber = require('fiber')
    local log = require('luatest.log')
    for attempt = 1, 3 do
        local dir = M.fresh_dir('thr')
        local config_file, uri = M.write_config(dir, opts.alias, opts.app_threads)
        local s = server:new({
            alias = opts.alias,
            config_file = config_file,
            net_box_uri = uri,
            net_box_credentials = {user = 'admin', password = 'secret'},
            env = M.env(opts.lua_dirs),
        })
        s:start({wait_until_ready = false})
        local deadline = clock.time() + 20
        local last
        while clock.time() < deadline do
            local ok, ready = pcall(function()
                s:connect_net_box()
                return s.net_box:eval(READY)
            end)
            if ok and ready then
                return s, dir
            end
            last = ok and ('not ready: ' .. tostring(ready)) or tostring(ready)
            fiber.sleep(0.1)
        end
        log.warn('%s server did not start (attempt %d, %s), killing it', opts.alias, attempt, last)
        s.process:kill('KILL')
        fiber.sleep(0.2)
        fio.rmtree(dir)
    end
    error(('the %s server did not start in three attempts'):format(opts.alias))
end

--- Drop a server of start() and remove its directory.
function M.stop(s, dir)
    if s ~= nil then
        s:drop()
    end
    if dir ~= nil then
        fio.rmtree(dir)
    end
end

return M

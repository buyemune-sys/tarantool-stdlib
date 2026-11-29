-- A round trip to an application thread: the built-in threads.call against
-- std.threads.call (doc/design/threads.md, section 5). The same contract:
-- one value there and back, to one thread chosen by number.
--
-- Per call latency, p50 and p99, from 1 fiber and from 50 concurrent ones;
-- the throughput of the latter. Not the harness of bench/harness.lua: that
-- one measures loops, this one needs every call's latency.
--
-- Run with tools/bench.sh bench/threads_call.lua. Needs Tarantool 3.8+ (a
-- thread number as the target) and writes its database under _build/.

local clock = require('clock')
local fio = require('fio')
local fiber = require('fiber')

local THREADS = 4
local CALLS = 2000
local CONCURRENCY = 50

local work_dir = fio.abspath('_build/bench-threads')
fio.mktree(work_dir)
box.cfg({app_threads = THREADS, work_dir = work_dir, log_level = 2})

local builtin = package.loaded['threads'] or require('experimental.threads')
local threads = require('std.threads')

builtin.eval('app', [[
    local path, cpath = ...
    package.path, package.cpath = path, cpath
    require('threads').export('raw_echo', function(x) return x end)
    require('std.threads').export('echo', function(_, x) return x end)
]], {package.path, package.cpath})

local function percentile(sorted, p)
    return sorted[math.max(1, math.ceil(p * #sorted))]
end

local function report(name, latencies, elapsed)
    table.sort(latencies)
    print(('| %s | %d | %.1f | %.1f | %.0f |'):format(name, #latencies,
        percentile(latencies, 0.5) * 1e6, percentile(latencies, 0.99) * 1e6,
        #latencies / elapsed))
end

local function run(name, call, concurrency)
    -- Warm up.
    for i = 1, 200 do
        call(i % THREADS + 1, i)
    end
    local latencies = {}
    local per_fiber = CALLS / concurrency
    local done = fiber.channel(concurrency)
    local start = clock.monotonic()
    for f = 1, concurrency do
        fiber.new(function()
            for i = 1, per_fiber do
                local target = (f + i) % THREADS + 1
                local t0 = clock.monotonic()
                call(target, i)
                latencies[#latencies + 1] = clock.monotonic() - t0
            end
            done:put(true)
        end)
    end
    for _ = 1, concurrency do
        done:get()
    end
    report(name, latencies, clock.monotonic() - start)
end

local function raw(target, x)
    local r = builtin.call('app', 'raw_echo', {x}, {target = target})
    assert(r[1][1] == x)
end

local function std(target, x)
    local ok, v = threads.call('app', 'echo', {x}, {target = target})
    assert(ok == true and v == x)
end

print(('### threads.call round trip (Tarantool %s, %d app threads, %d calls, %s/%s)'):format(
    box.info.version, THREADS, CALLS, jit.os, jit.arch))
print()
print('| case | calls | p50 µs | p99 µs | calls/s |')
print('|---|---:|---:|---:|---:|')
for _, c in ipairs({1, CONCURRENCY}) do
    run(('built-in, %d fiber(s)'):format(c), raw, c)
    run(('std.threads, %d fiber(s)'):format(c), std, c)
end
print()
os.exit(0)

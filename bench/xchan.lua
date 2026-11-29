-- std.experimental.xchan against the built-in threads.call, on one contract
-- (doc/design/threads.md, section 5): a request with a small payload served
-- by an application thread. Measured:
--   * one way: TX puts, consumers in application threads take; the time and
--     the CPU of the whole process per message;
--   * round trip: a request through the channel and a reply through a reply
--     channel of the caller, against threads.call of an exported function;
--     p50/p99 per call, sequential (one fiber) and concurrent (50 fibers);
-- with 1 and 2 application threads serving. Run by tools/bench.sh, which runs
-- the JIT on and off in separate processes (B2). The CPU is os.clock() of the
-- process: all threads, the waiting ones included.

local clock = require('clock')
local fio = require('fio')
local fiber = require('fiber')

local THREADS = 2
local dir = fio.pathjoin(fio.cwd(), '_build', 'var', 'bench-xchan')
fio.rmtree(dir)
fio.mktree(dir)
box.cfg({app_threads = THREADS, work_dir = dir, log = fio.pathjoin(dir, 'tarantool.log')})

local threads = require('threads')
local xchan = require('std.experimental.xchan')

local SIZE = 4096
local ONE_WAY = 200000
local CALLS = 20000
local CONCURRENCY = 50

-- The serving side in every application thread.
threads.eval('app', [=[
    local fiber = require('fiber')
    local threads = require('threads')
    local xchan = require('std.experimental.xchan')
    local SIZE = ...
    threads.export('echo', function(x) return x end)
    threads.export('serve', function(name, fibers)
        local req = xchan.open(name, {size = SIZE})
        local replies = {}
        for _ = 1, fibers do
            fiber.create(function()
                while true do
                    local ok, r = req:get()
                    if ok ~= true then
                        return
                    end
                    local rep = replies[r[1]]
                    if rep == nil then
                        rep = xchan.open(r[1], {size = SIZE})
                        replies[r[1]] = rep
                    end
                    rep:put(r[2])
                end
            end)
        end
        return true
    end)
    threads.export('drain', function(name, report)
        fiber.create(function()
            local ch = xchan.open(name, {size = SIZE})
            local out = xchan.open(report, {size = SIZE})
            local n = 0
            while true do
                local ok = ch:get()
                if ok ~= true then
                    break
                end
                n = n + 1
            end
            out:put(n)
        end)
        return true
    end)
]=], {SIZE})

local function percentile(sorted, p)
    return sorted[math.max(1, math.ceil(p * #sorted))]
end

local function row(name, n, wall, cpu, lat)
    local p50, p99 = '-', '-'
    if lat ~= nil then
        table.sort(lat)
        p50 = ('%.1f'):format(percentile(lat, 0.5) * 1e6)
        p99 = ('%.1f'):format(percentile(lat, 0.99) * 1e6)
    end
    print(('| %s | %d | %.2f | %.2f | %s | %s |'):format(name, n, wall / n * 1e6, cpu / n * 1e6, p50, p99))
end

local function measure(fn)
    collectgarbage('collect')
    local c0, t0 = os.clock(), clock.monotonic()
    local lat = fn()
    return clock.monotonic() - t0, os.clock() - c0, lat
end

local seq = 0
local function fresh(prefix)
    seq = seq + 1
    return ('bench_%s_%d'):format(prefix, seq)
end

local function one_way(serving)
    local name, report = fresh('oneway'), fresh('report')
    local ch = xchan.open(name, {size = SIZE})
    local out = xchan.open(report, {size = SIZE})
    for i = 1, serving do
        threads.call('app', 'drain', {name, report}, {target = i})
    end
    local wall, cpu = measure(function()
        for i = 1, ONE_WAY do
            assert(ch:put(i))
        end
        ch:close()
        local n = 0
        for _ = 1, serving do
            local _, k = out:get({timeout = 60})
            n = n + k
        end
        assert(n == ONE_WAY, n)
    end)
    row(('xchan one way, %d thread(s)'):format(serving), ONE_WAY, wall, cpu)
    ch:release()
    out:release()
end

-- Run `calls` calls of `call(i)` in `fibers` fibers; the latencies of all.
local function concurrently(fibers, calls, call)
    local lat, left, done = {}, fibers, fiber.cond()
    local per = calls / fibers
    for f = 1, fibers do
        fiber.create(function()
            local ctx = call(nil, f)
            for i = 1, per do
                local t0 = clock.monotonic()
                call(ctx, i)
                lat[#lat + 1] = clock.monotonic() - t0
            end
            left = left - 1
            if left == 0 then
                done:signal()
            end
        end)
    end
    done:wait()
    return lat
end

local function round_trip(serving, fibers)
    local name = fresh('req')
    local req = xchan.open(name, {size = SIZE})
    for i = 1, serving do
        threads.call('app', 'serve', {name, fibers}, {target = i})
    end
    local wall, cpu, lat = measure(function()
        return concurrently(fibers, CALLS, function(ctx, i)
            if ctx == nil then
                local rep_name = fresh('rep')
                return {rep_name, xchan.open(rep_name, {size = SIZE})}
            end
            assert(req:put({ctx[1], i}))
            local ok, v = ctx[2]:get()
            assert(ok and v == i)
        end)
    end)
    row(('xchan round trip, %d thread(s), %d fiber(s)'):format(serving, fibers), CALLS, wall, cpu, lat)
    req:close()
    req:release()
end

local function threads_call(serving, fibers)
    local wall, cpu, lat = measure(function()
        return concurrently(fibers, CALLS, function(ctx, i)
            if ctx == nil then
                return {}
            end
            local r = threads.call('app', 'echo', {i}, {target = 1 + i % serving})
            assert(r[1][1] == i)
        end)
    end)
    row(('threads.call round trip, %d thread(s), %d fiber(s)'):format(serving, fibers), CALLS, wall, cpu, lat)
end

print(('### xchan vs threads.call (JIT %s)'):format(jit.status() and 'on' or 'off'))
print()
print(('Tarantool %s, %s, %s, %s'):format(box.info.version, jit.os, jit.arch, os.date('!%Y-%m-%dT%H:%M:%SZ')))
print()
print('| case | ops | wall us/op | CPU us/op | p50 us | p99 us |')
print('|---|---:|---:|---:|---:|---:|')
for _, serving in ipairs({1, 2}) do
    one_way(serving)
end
for _, serving in ipairs({1, 2}) do
    for _, fibers in ipairs({1, CONCURRENCY}) do
        round_trip(serving, fibers)
        threads_call(serving, fibers)
    end
end
print()
os.exit(0)

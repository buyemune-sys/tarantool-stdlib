-- Benchmark harness (CONVENTIONS.md: B2, B3, B4, P5).
--
-- A benchmark file calls harness.run with its cases. The JIT mode is the
-- process's, set by tools/bench.sh through STD_BENCH_JIT, so on and off run
-- in separate processes (B2). For each case the harness reports per
-- operation:
--   * time: median and p10-p90 over the runs, after the warm-up runs;
--   * Lua heap: bytes allocated (misc.getmetrics().gc_allocated) over one
--     run divided by the operations, minus the same for an empty loop. These
--     are bytes allocated in the interval, not live heap growth (B3);
--   * JIT counters: deltas of jit_trace_abort and jit_snap_restore over the
--     timed runs. They are process-wide diagnostics, a hint where to look,
--     not proof about the case (B3).
-- Memory outside the Lua heap (malloc, ibuf) is not seen here.

local clock = require('clock')

local M = {}

local function percentile(sorted, p)
    local i = math.max(1, math.ceil(p * #sorted))
    return sorted[i]
end

-- A loop of its own for every case: traces belong to bytecode, so a loop
-- shared by the cases would run the second case on the trace recorded for
-- the first one. load() gives each case a new prototype.
local LOOP = 'local fn, ops = ... for i = 1, ops do fn(i) end'

local function new_loop(name)
    return assert(load(LOOP, '=bench loop: ' .. name))
end

local function bytes_per_op(loop, fn, ops)
    collectgarbage('collect')
    local before = misc.getmetrics().gc_allocated
    loop(fn, ops)
    return (misc.getmetrics().gc_allocated - before) / ops
end

local function measure(loop, fn, ops, runs, warmup)
    for _ = 1, warmup do
        loop(fn, ops)
    end
    local m0 = misc.getmetrics()
    local times = {}
    for r = 1, runs do
        collectgarbage('collect')
        local t0 = clock.monotonic64()
        loop(fn, ops)
        times[r] = tonumber(clock.monotonic64() - t0) / ops
    end
    local m1 = misc.getmetrics()
    table.sort(times)
    return {
        median = percentile(times, 0.5),
        p10 = percentile(times, 0.1),
        p90 = percentile(times, 0.9),
        trace_abort = m1.jit_trace_abort - m0.jit_trace_abort,
        snap_restore = m1.jit_snap_restore - m0.jit_snap_restore,
    }
end

local function empty() end

--- Run the cases of one benchmark and print a Markdown table.
---
--- spec.name     what is measured;
--- spec.ops      operations per run;
--- spec.runs     timed runs (default 15);
--- spec.warmup   untimed runs before them (default 3);
--- spec.input    what the input is: short, medium or long (B4);
--- spec.cases    a list of {name = ..., main = true|nil, fn = function(i)}.
---               The main case is the one the benchmark is about.
function M.run(spec)
    local runs = spec.runs or 15
    local warmup = spec.warmup or 3
    local jit_mode = jit.status() and 'on' or 'off'
    local baseline = bytes_per_op(new_loop('empty'), empty, spec.ops)

    print(('### %s (%s input, JIT %s)'):format(spec.name, spec.input, jit_mode))
    print()
    print(('Tarantool %s, %s, %s, %d ops x %d runs, %s'):format(
        box.info and box.info.version or _TARANTOOL, jit.os, jit.arch,
        spec.ops, runs, os.date('!%Y-%m-%dT%H:%M:%SZ')))
    print()
    print('| case | ns/op median | p10-p90 | Lua heap B/op | trace aborts | snap restores |')
    print('|---|---:|---:|---:|---:|---:|')
    for _, case in ipairs(spec.cases) do
        local loop = new_loop(case.name)
        local r = measure(loop, case.fn, spec.ops, runs, warmup)
        local bytes = bytes_per_op(loop, case.fn, spec.ops) - baseline
        print(('| %s%s | %.1f | %.1f-%.1f | %.1f | %d | %d |'):format(
            case.name, case.main and ' (main)' or '', r.median, r.p10, r.p90,
            math.max(bytes, 0), r.trace_abort, r.snap_restore))
    end
    print()
end

return M

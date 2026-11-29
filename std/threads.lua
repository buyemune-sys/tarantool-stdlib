--- Calls between application threads, in the library's forms
--- (doc/design/threads.md, section 3). Tarantool 3.7+.
---
--- ```lua
--- local threads = require('std.threads')
--- -- In a thread: fn runs in a fiber bound to a context with the caller's deadline.
--- threads.export('resize', function(ctx, image) ... end)
--- -- One thread, the form wait: true, ... | false, err | nil, err.
--- local ok, res = threads.call('app', 'resize', {img}, {target = 'any', ctx = ctx, timeout = 2})
--- -- Every thread of a group: an entry per thread, partial results kept.
--- local results = threads.call_all('app', 'reload', {}, {timeout = 5})
--- threads.install('app', 'myapp.worker')
--- ```
---
--- ```moonscript
--- threads.export 'resize', (ctx, image) -> resize image
--- ok, res = threads.call 'app', 'resize', {img}, target: 'any', timeout: 2
--- ```
---
--- Unlike the built-in `threads` module:
---   * calls have a deadline: `opts.timeout` and `opts.ctx`; the absolute
---     deadline, the earlier of the two, travels to the thread, and the
---     handler runs with a context that has it;
---   * a cancellation of `opts.ctx`, or a timeout, sends a cancellation to
---     the thread, which cancels the handler's fiber;
---   * the deadline is one for both sides: if the thread sees it first and
---     cancels the handler, the caller still gets the TIMEOUT of its wait,
---     not a cancellation;
---   * results keep their number, trailing nils and nil versus box.NULL;
---   * failures are returned, not thrown: no error of any thread is lost;
---   * the target thread is chosen here, so work and cancellations go to the
---     same thread: a number, 'any' (at random) or 'least_busy' (the fewest
---     calls in flight from this thread — a local view, not the load of the
---     thread).
---
--- A cancellation is best effort. One that overtakes its call leaves a
--- tombstone in the thread for at most `tombstone_ttl` seconds, or until the
--- call's deadline; outside that window it may be lost. A thread stuck
--- without a yield gets no cancellation. A call is never retried: it may
--- have had its effect before a reply was lost.
---
--- State, per Lua machine (S3): the handlers exported here, the requests
--- running here, tombstones, the calls in flight from here, the
--- cancellations being sent, the sizes of thread groups (a cache: groups
--- change only with a restart). It lives in the Lua registry
--- (std/internal/rpc.lua), so it survives a reload (S4): exporting a name
--- again replaces its handler, which the built-in export cannot do.
---
--- Tarantool 3.7 cannot address one thread of a group: there `target` is
--- 'any' only (a number or 'least_busy' is a programmer error), a
--- cancellation goes to every thread of the group, and call_all is one
--- built-in call for all threads, so an entry keeps its result only if the
--- call as a whole ended before the wait. On 3.7 thread groups come from
--- threads.groups of the config only (box.cfg{app_threads} makes none);
--- 3.9 also makes the group 'app' from box.cfg{app_threads}.
---
--- The library's own objects (contexts, tasks, events) do not cross threads:
--- passing one, nested ones included, is a programmer error. So are
--- functions and userdata.

local args = require('std.internal.args')
local ctxcore = require('std.internal.ctxcore')
local module = require('std.internal.module')
local raise = require('std.internal.raise')
local rpc = require('std.internal.rpc')
local uuid = require('uuid')

local unpack = unpack
local now = ctxcore.now

local builtin = rpc.find_builtin()
if builtin == nil then
    raise.misuse('std.threads needs application threads: Tarantool 3.7 or later')
end

local CALL_OPTS = {
    target = function(v)
        return (type(v) == 'number' and v >= 1 and v == math.floor(v))
            or v == 'any' or v == 'least_busy', "a thread number, 'any' or 'least_busy'"
    end,
    ctx = ctxcore.check,
    timeout = 'duration',
}
local CALL_ALL_OPTS = {ctx = ctxcore.check, timeout = 'duration'}

-- The groups of this instance, or nil and the error of the built-in module
-- when threads are not configured (3.7 and 3.8 without threads.groups in the
-- config: their info() throws THREADS_NOT_CONFIGURED).
local function builtin_groups()
    local ok, info = pcall(builtin.info)
    if not ok then
        return nil, raise.from_lua(info)
    end
    return info.groups or {}
end

-- The size of a group, or nil and the error to return. Found sizes are
-- cached: thread groups change only with a restart.
local function group_size(group)
    local cache = rpc.group_sizes()
    local size = cache[group]
    if size ~= nil then
        return size
    end
    local groups, err = builtin_groups()
    if groups == nil then
        return nil, err
    end
    for _, g in ipairs(groups) do
        if g.name == group then
            cache[group] = g.size
            return g.size
        end
    end
    return nil, box.error.new(box.error.NO_SUCH_THREAD_GROUP, group)
end

local function least_busy(group, size)
    local best, best_n = 1, math.huge
    local start = math.random(size)
    for k = 0, size - 1 do
        local i = (start + k - 1) % size + 1
        local n = rpc.in_flight(group, i)
        if n < best_n then
            best, best_n = i, n
        end
    end
    return best
end

-- The one absolute deadline of a call: the earlier of the context's and
-- now + timeout, taken once.
local function deadline_of(o)
    local deadline
    if o.timeout ~= nil then
        deadline = now() + o.timeout
    end
    if o.ctx ~= nil then
        local d = o.ctx:deadline()
        if d ~= nil and (deadline == nil or d < deadline) then
            deadline = d
        end
    end
    return deadline
end

local function check_call(where, group, name, call_args)
    if type(group) ~= 'string' then
        raise.misuse('%s: group name expected, got %s', where, type(group))
    end
    if type(name) ~= 'string' then
        raise.misuse('%s: function name expected, got %s', where, type(name))
    end
    if not args.is_absent(call_args) and type(call_args) ~= 'table' then
        raise.misuse('%s: arguments must be a table, got %s', where, type(call_args))
    end
    if args.is_absent(call_args) then
        return rpc.pack_values(0, {})
    end
    rpc.check_sendable(where, call_args)
    local n = call_args.n
    if type(n) ~= 'number' then
        n = #call_args
    end
    return rpc.pack_values(n, call_args)
end

local outcome = rpc.outcome
local expired_error = rpc.expired_error

-- Wait for one started call. Returns the form wait. The caller's own
-- cancellation (E9) sends the cancellation without a yield and is thrown on.
local function finish(task, group, target, id, deadline, ctx)
    local join_opts = {ctx = ctx}
    if deadline ~= nil then
        join_opts.timeout = math.max(0, deadline - now())
    end
    local r = args.pack(pcall(task.join, task, join_opts))
    if not r[1] then
        task:abandon()
        rpc.send_cancel(builtin, group, target, id, deadline)
        error(r[2], 0)
    end
    if r[2] == nil then
        task:abandon()
        rpc.send_cancel(builtin, group, target, id, deadline)
        return nil, r[3]
    end
    -- r[3] and r[4]: pcall's ok and the result of the built-in call.
    return outcome(r[2], r[3], r[4])
end

local call_all_at_once

local function begin(group, target, name, packed, deadline)
    local id = uuid.str()
    local env = {id = id, deadline = deadline}
    return rpc.start(builtin, group, target, name, env, packed), id
end

local function entry(i, ok, ...)
    if ok == true then
        local n = select('#', ...)
        local values = {n = n, ...}
        return {thread = i, ok = true, values = values}
    end
    return {thread = i, ok = ok, err = (...)}
end

-- call_all where the built-in call cannot address one thread (3.7): one
-- call with target 'all'. It ends for all threads at once, so a timeout
-- leaves no partial results.
call_all_at_once = function(group, name, packed, size, deadline, ctx, cause)
    local results = {}
    if cause == nil and not rpc.can_start() then
        cause = raise.new('Overloaded', ('more than %d calls in flight'):format(rpc.limits.max_in_flight))
    end
    if cause ~= nil then
        for i = 1, size do
            results[i] = {thread = i, err = cause}
        end
        return results
    end
    local task, id = begin(group, 'all', name, packed, deadline)
    local join_opts = {ctx = ctx}
    if deadline ~= nil then
        join_opts.timeout = math.max(0, deadline - now())
    end
    local r = args.pack(pcall(task.join, task, join_opts))
    if not r[1] then
        task:abandon()
        rpc.send_cancel(builtin, group, 'any', id, deadline)
        error(r[2], 0)
    end
    if r[2] == nil then
        task:abandon()
        rpc.send_cancel(builtin, group, 'any', id, deadline)
        for i = 1, size do
            results[i] = {thread = i, err = r[3]}
        end
        return results
    end
    local inner_ok, res = r[3], r[4]
    for i = 1, size do
        local env = inner_ok and res and res[i] and res[i][1]
        if not inner_ok then
            results[i] = {thread = i, ok = false, err = raise.from_lua(res)}
        elseif type(env) ~= 'table' then
            results[i] = {thread = i, ok = false, err = raise.from_lua('std.threads: a malformed reply')}
        elseif env.ok then
            local v = rpc.unpack_values(env.values)
            results[i] = entry(i, true, unpack(v, 1, v.n))
        elseif env.expired then
            results[i] = {thread = i, err = expired_error(env.err)}
        else
            results[i] = {thread = i, ok = false, err = env.err}
        end
    end
    return results
end

local function overloaded()
    return raise.new('Overloaded', ('more than %d calls in flight'):format(rpc.limits.max_in_flight))
end

local M = {}

--- Export `fn(ctx, ...)` under `name` in this thread. A call runs it as a
--- std.fiber task whose context has the caller's deadline; a cancellation
--- of the call cancels the task and its fiber. Its results, its failure or
--- its cancellation go back to the caller.
---
--- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: none; alloc: O(1)
---@param name string
---@param fn fun(ctx: Context, ...): ...
function M.export(name, fn)
    if type(name) ~= 'string' or name == '' then
        raise.misuse('threads.export: function name expected, got %s', type(name))
    end
    if not args.is_callable(fn) then
        raise.misuse('threads.export: function expected, got %s', type(fn))
    end
    rpc.register(builtin, name, fn)
end

--- Call `name` exported with threads.export in one thread of `group`.
---
--- The form wait: `true, ...` — the handler returned `...`, with the same
--- number of values, trailing nils and nil versus box.NULL kept;
--- `false, err` — the handler failed or was cancelled, or the call could not
--- be made (no such group or function): the error as it is; `nil, err` — this
--- wait ended first: TIMEOUT, Cancelled, or Overloaded when too many calls
--- are in flight. After a wait ends early a cancellation is sent to the
--- thread. A reply that came before the deadline wins.
---
--- `args` is a dense array, or has `n` for the number of arguments.
---
--- Contract: yields: yes; throws: misuse, cancel; returns: wait; fails: TIMEOUT, Cancelled, Overloaded, dynamic; mutates: none; alloc: O(#args)
---@param group string
---@param name string
---@param call_args? table
---@param opts? { target?: integer|'any'|'least_busy', ctx?: Context, timeout?: number }
function M.call(group, name, call_args, opts)
    local packed = check_call('threads.call', group, name, call_args)
    local o = args.opts('threads.call', opts, CALL_OPTS)
    local size, group_err = group_size(group)
    if size == nil then
        return false, group_err
    end
    local target = o.target or 'any'
    if not rpc.numeric_targets(builtin) then
        -- 3.7: the built-in call cannot address one thread.
        if target ~= 'any' then
            raise.misuse('threads.call: target %s needs Tarantool 3.8 or later', tostring(target))
        end
    elseif target == 'any' then
        target = math.random(size)
    elseif target == 'least_busy' then
        target = least_busy(group, size)
    elseif target > size then
        return false, box.error.new(box.error.NO_SUCH_THREAD, target, size)
    end
    local deadline = deadline_of(o)
    if o.ctx ~= nil then
        local cause = o.ctx:err()
        if cause ~= nil then
            return nil, cause
        end
    end
    if not rpc.can_start() then
        return nil, overloaded()
    end
    local task, id = begin(group, target, name, packed, deadline)
    return finish(task, group, target, id, deadline, o.ctx)
end

--- Call `name` in every thread of `group` at once.
---
--- Always a table, an entry per thread (A13): `{thread = i, ok = true,
--- values = {n = ..., ...}}`, `{thread = i, ok = false, err = ...}`, or
--- `{thread = i, err = ...}` (ok is nil: the wait ended first). Entries that
--- finished before the deadline keep their results. An unknown group is a
--- programmer error.
---
--- Contract: yields: yes; throws: misuse, cancel; returns: value; fails: none; mutates: none; alloc: O(threads)
---@param group string
---@param name string
---@param call_args? table
---@param opts? { ctx?: Context, timeout?: number }
---@return table[]
function M.call_all(group, name, call_args, opts)
    local packed = check_call('threads.call_all', group, name, call_args)
    local o = args.opts('threads.call_all', opts, CALL_ALL_OPTS)
    local size, group_err = group_size(group)
    if size == nil then
        raise.misuse('threads.call_all: %s', group_err.message)
    end
    local deadline = deadline_of(o)
    local results = {}
    local started = {}
    local cause = o.ctx and o.ctx:err()
    if not rpc.numeric_targets(builtin) then
        return call_all_at_once(group, name, packed, size, deadline, o.ctx, cause)
    end
    for i = 1, size do
        if cause ~= nil then
            results[i] = {thread = i, err = cause}
        elseif not rpc.can_start() then
            results[i] = {thread = i, err = overloaded()}
        else
            local task, id = begin(group, i, name, packed, deadline)
            started[i] = {task = task, id = id}
        end
    end
    for i = 1, size do
        local s = started[i]
        if s ~= nil then
            local r = args.pack(finish(s.task, group, i, s.id, deadline, o.ctx))
            if r[1] == true then
                local values = {n = r.n - 1}
                for k = 2, r.n do
                    values[k - 1] = r[k]
                end
                results[i] = {thread = i, ok = true, values = values}
            else
                results[i] = {thread = i, ok = r[1], err = r[2]}
            end
        end
    end
    return results
end

--- `require(module)` in every thread of `group`. Idempotent: require loads a
--- module once per thread. The module calls threads.export itself.
---
--- Contract: yields: yes; throws: misuse; returns: value; fails: dynamic; mutates: none; alloc: O(threads)
---@param group string
---@param module_name string
---@return true|nil ok
---@return box.error|nil err the first failure
function M.install(group, module_name)
    if type(group) ~= 'string' then
        raise.misuse('threads.install: group name expected, got %s', type(group))
    end
    if type(module_name) ~= 'string' or module_name == '' then
        raise.misuse('threads.install: module name expected, got %s', type(module_name))
    end
    local size, group_err = group_size(group)
    if size == nil then
        return nil, group_err
    end
    -- One thread at a time where they can be addressed; all at once on 3.7.
    local targets = {}
    if rpc.numeric_targets(builtin) then
        for i = 1, size do
            targets[i] = i
        end
    else
        targets[1] = 'all'
    end
    for _, target in ipairs(targets) do
        local ok, err = pcall(builtin.eval, group, 'require(...)', {module_name}, {target = target})
        if not ok then
            return nil, raise.from_lua(err)
        end
    end
    return true
end

--- The thread groups of this instance: `{{name = 'tx', size = 1}, ...}`, or
--- nil and an error when threads are not configured (3.7, 3.8 without
--- threads.groups in the config).
---
--- Contract: yields: no; throws: none; returns: value; fails: dynamic; mutates: none; alloc: O(groups)
function M.groups()
    local groups, err = builtin_groups()
    if groups == nil then
        return nil, err
    end
    local out = {}
    for i, g in ipairs(groups) do
        out[i] = {name = g.name, size = g.size}
    end
    return out
end

return module.strict('std.threads', M)

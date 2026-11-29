--- Calls between application threads: the wire format and the receiver
--- (doc/design/threads.md, section 3).
---
--- Internal and unstable (S5). The state here is per Lua machine, that is per
--- thread, by nature: the handlers exported here, the requests running here,
--- the tombstones of cancellations that came before their call, the calls
--- this thread has in flight and the cancellations it is sending. It is
--- listed in the header of std/threads.lua (S3).
---
--- It lives in the Lua registry, not in this module, so it survives a reload
--- (S4): the built-in threads.export cannot replace a function, so the
--- functions exported there are trampolines, exported once per Lua machine,
--- that look up the dispatch of the module loaded now.

local clock = require('clock')
local fiber = require('fiber')

local args = require('std.internal.args')
local class = require('std.internal.class')
local context = require('std.context')
local ctxcore = require('std.internal.ctxcore')
local errors = require('std.errors')
local raise = require('std.internal.raise')
local sfiber = require('std.fiber')
local wait = require('std.internal.wait')

local unpack = unpack
local now = clock.monotonic

local M = {}

local REGISTRY_KEY = 'std.internal.rpc'
local state = debug.getregistry()[REGISTRY_KEY]
if state == nil then
    state = {
        handlers = {},
        requests = {},
        tombs = {},
        tomb_order = {},
        tomb_head = 1,
        exported = false,
        in_flight = {},
        in_flight_total = 0,
        cancels_active = 0,
        group_sizes = {},
    }
    debug.getregistry()[REGISTRY_KEY] = state
end

-- {{{ the built-in module

--- The built-in module of application threads: `threads` (3.9+), else
--- `experimental.threads` (3.7, 3.8). Falls back to the old name only when
--- the new one is not found; any other error of loading it is thrown on.
--- Returns nil if neither exists (before 3.7).
function M.find_builtin()
    local loaded = package.loaded['threads'] or package.loaded['experimental.threads']
    if loaded ~= nil then
        return loaded
    end
    for _, name in ipairs({'threads', 'experimental.threads'}) do
        local ok, mod = pcall(require, name)
        if ok then
            return mod
        end
        if not tostring(mod):find(("module '%s' not found"):format(name), 1, true) then
            error(mod, 0)
        end
    end
    return nil
end

local numeric_targets

--- Whether the built-in call takes a thread number as its target (3.8+).
--- 3.7 takes only 'any' and 'all'. Found out by a call to TX with a target
--- of 1 and a function that does not exist: 3.7 refuses the option, later
--- versions say there is no such function. Kept once known; not kept while
--- threads are not configured.
function M.numeric_targets(builtin)
    if numeric_targets == nil then
        local ok, err = pcall(builtin.call, 'tx', '__std.threads.probe', {}, {target = 1})
        if ok then
            numeric_targets = true
        elseif raise.is_error(err) and err.name == 'THREADS_NOT_CONFIGURED' then
            return true
        else
            numeric_targets = not tostring(raise.is_error(err) and err.message or err):find("'target'", 1, true)
        end
    end
    return numeric_targets
end

-- }}}

-- {{{ limits

--- The limits of this thread. Tests may lower them. Kept across reloads.
state.limits = state.limits or {
    -- Calls of this thread in flight; a call over it fails with Overloaded.
    max_in_flight = 4096,
    -- Cancellations being sent at once; one over it is dropped and counted.
    max_cancels = 64,
    -- How long one cancellation is sent before it is given up.
    cancel_timeout = 5,
    -- How long after its deadline a call still waits for a late reply, so
    -- that it is counted in flight while the work goes on. Without a
    -- deadline a call waits as long as the built-in call does.
    linger = 60,
    -- Tombstones: how many, and for how long at most.
    max_tombstones = 4096,
    tombstone_ttl = 60,
}

M.limits = state.limits

--- Counters of what was given up, for observability.
state.dropped = state.dropped or {cancels = 0, lingered = 0}
M.dropped = state.dropped

-- }}}

-- {{{ the wire

local SEQ = {__serialize = 'seq'}

--- Pack `n` values of `t` for the wire, keeping their number, trailing nils
--- and the difference between nil and box.NULL: msgpack has one nil, so the
--- positions of Lua nils go apart.
function M.pack_values(n, t)
    local v, nils = setmetatable({}, SEQ), nil
    for i = 1, n do
        local x = t[i]
        if type(x) == 'nil' then
            v[i] = box.NULL
            nils = nils or setmetatable({}, SEQ)
            nils[#nils + 1] = i
        else
            v[i] = x
        end
    end
    return {n = n, v = v, nils = nils}
end

--- The values packed by pack_values, as a table with `n`.
function M.unpack_values(packed)
    local n = packed.n
    local out = {n = n}
    local v = packed.v
    for i = 1, n do
        out[i] = v[i]
    end
    if packed.nils ~= nil then
        for _, i in ipairs(packed.nils) do
            out[i] = nil
        end
    end
    return out
end

-- Refuse what must not cross a thread: the library's own objects (they live
-- in their thread and msgpack would turn them into an empty array without a
-- word), functions, coroutines and userdata.
local function check_sendable(where, value, seen)
    local t = type(value)
    if t == 'function' or t == 'thread' or t == 'userdata' then
        raise.misuse('%s: a %s cannot be sent to another thread', where, t)
    end
    if class.is_library_object(value) or ctxcore.state(value) ~= nil then
        raise.misuse('%s: %s is an object of this thread and cannot be sent to another thread',
                     where, tostring(value))
    end
    if t == 'table' and not seen[value] then
        seen[value] = true
        for k, v in pairs(value) do
            check_sendable(where, k, seen)
            check_sendable(where, v, seen)
        end
    end
end

function M.check_sendable(where, value)
    check_sendable(where, value, {})
end

-- }}}

-- {{{ the receiver

M.DISPATCH = '__std.threads.dispatch'
M.CANCEL = '__std.threads.cancel'

local function prune_tombs()
    local t = now()
    local limits = M.limits
    local order = state.tomb_order
    while state.tomb_head <= #order do
        local entry = order[state.tomb_head]
        local live = #order - state.tomb_head + 1
        if entry.expires > t and live <= limits.max_tombstones then
            break
        end
        if state.tombs[entry.id] == entry then
            state.tombs[entry.id] = nil
        end
        order[state.tomb_head] = nil
        state.tomb_head = state.tomb_head + 1
    end
    if state.tomb_head > 1024 and state.tomb_head > #order then
        state.tomb_order, state.tomb_head = {}, 1
    end
end

local function add_tomb(id, until_)
    local expires = now() + M.limits.tombstone_ttl
    if type(until_) == 'number' and until_ < expires then
        expires = until_
    end
    local entry = {id = id, expires = expires}
    state.tombs[id] = entry
    state.tomb_order[#state.tomb_order + 1] = entry
    prune_tombs()
end

local function failure(err)
    return {ok = false, err = err}
end

-- The call ran out of its own deadline in this thread: before the handler
-- started, or the handler was cancelled by it. The caller reports that as
-- the TIMEOUT of its wait, the same as when its own wait ends first: the
-- deadline is one, and which side sees it first is a race.
local function expired(err)
    return {ok = false, expired = true, err = err}
end

-- The built-in export of this thread: runs a handler for one request. The
-- request is registered by its id before the handler starts, after the
-- tombstone and the deadline are checked, all without a yield; the handler
-- runs as a task bound to the request's context, so a cancellation reaches
-- its fiber.
local function dispatch(name, env, packed)
    local fn = state.handlers[name]
    if fn == nil then
        return failure(box.error.new(box.error.NO_SUCH_FUNCTION, name))
    end
    local id = env.id
    prune_tombs()
    if state.tombs[id] ~= nil then
        state.tombs[id] = nil
        return failure(raise.new('Cancelled', ('call %s was cancelled before it started'):format(name)))
    end
    local deadline = env.deadline
    local ctx
    if type(deadline) == 'number' then
        ctx = context.with_deadline(context.background(), deadline)
    else
        ctx = context.with_cancel(context.background())
    end
    local cause = ctx:err()
    if cause ~= nil then
        return expired(cause)
    end
    state.requests[id] = ctx
    local rec = ctxcore.state(ctx)
    local a = M.unpack_values(packed)
    -- The handler runs in a fiber of its own, bound to the request's
    -- context: a cancellation of the request cancels that fiber. A plain
    -- fiber, not a std.fiber task: measured cheaper per call.
    local run = {cond = fiber.cond(), finished = false}
    local f = fiber.new(function()
        local r = args.pack(pcall(fn, ctx, unpack(a, 1, a.n)))
        run.cancelled = not pcall(fiber.testcancel) or ctxcore.err(rec) ~= nil
        run.r, run.finished = r, true
        run.cond:broadcast()
    end)
    f:name('std.threads.' .. name, {truncate = true})
    local function cancel_handler()
        if not run.finished and f:status() ~= 'dead' then
            f:cancel()
        end
    end
    ctxcore.attach(rec, cancel_handler)
    local ok, err = pcall(wait.on, run.cond, function()
        return run.finished
    end)
    ctxcore.detach(rec, cancel_handler)
    state.requests[id] = nil
    if not ok then
        -- This handler fiber itself was cancelled (shutdown): E9.
        ctx:cancel()
        error(err, 0)
    end
    local r = run.r
    if run.cancelled then
        local cause = ctxcore.err(rec)
        local cancelled = raise.new('Cancelled', ('call %s was cancelled'):format(name))
        if cause ~= nil then
            cancelled:set_prev(cause)
        end
        if errors.is(cause, 'TIMEOUT') then
            return expired(cancelled)
        end
        return failure(cancelled)
    end
    if r[1] then
        local values = {}
        for i = 2, r.n do
            values[i - 1] = r[i]
        end
        return {ok = true, values = M.pack_values(r.n - 1, values)}
    end
    return failure(raise.from_lua(r[2]))
end

-- The built-in export of this thread: cancels a request by its id. A
-- request not seen yet gets a tombstone, bounded in time and number, so a
-- cancellation that overtook its call is not lost. A late or repeated one
-- does no harm, and a cancellation never runs a call.
local function cancel(id, until_)
    local ctx = state.requests[id]
    if ctx ~= nil then
        ctx:cancel()
        return true
    end
    add_tomb(id, until_)
    return false
end

-- The current module's functions, for the trampolines.
state.dispatch = dispatch
state.cancel = cancel

--- Register `fn` under `name` in this thread. A later registration of the
--- same name replaces it, so a reloaded module exports again (S4).
function M.register(builtin, name, fn)
    if not state.exported then
        builtin.export(M.DISPATCH, function(...)
            return state.dispatch(...)
        end)
        builtin.export(M.CANCEL, function(...)
            return state.cancel(...)
        end)
        state.exported = true
    end
    state.handlers[name] = fn
end

--- What the receiver holds now, for tests.
function M.receiver_state()
    local requests, tombs = 0, 0
    for _ in pairs(state.requests) do
        requests = requests + 1
    end
    for _ in pairs(state.tombs) do
        tombs = tombs + 1
    end
    return {requests = requests, tombstones = tombs}
end

-- }}}

-- {{{ the sender

--- The cache of group sizes: groups change only with a restart. Only
--- found groups are kept.
function M.group_sizes()
    state.group_sizes = state.group_sizes or {}
    return state.group_sizes
end

function M.in_flight(group, target)
    local by_group = state.in_flight[group]
    return by_group and by_group[target] or 0
end

function M.in_flight_total()
    return state.in_flight_total
end

function M.can_start()
    return state.in_flight_total < M.limits.max_in_flight
end

local function count(group, target, delta)
    local by_group = state.in_flight[group]
    if by_group == nil then
        by_group = {}
        state.in_flight[group] = by_group
    end
    by_group[target] = (by_group[target] or 0) + delta
    state.in_flight_total = state.in_flight_total + delta
end

-- A call in flight: a plain fiber around the built-in call and a cond. Not a
-- std.fiber task: that would cost two contexts, a class instance and a
-- task per call, measured to be most of the overhead (bench/threads_call).
local Call = {}
Call.__index = Call

--- Wait for the reply. `true, pcall_ok, result` when the built-in call
--- returned or threw; `nil, err` when this wait ended first (TIMEOUT,
--- Cancelled). The call goes on after that: see abandon.
function Call:join(opts)
    local timeout, rec
    if opts ~= nil then
        timeout = opts.timeout
        rec = opts.ctx and ctxcore.state(opts.ctx)
    end
    local ok, err = wait.on(self.cond, function()
        return self.done
    end, timeout, rec)
    if ok == nil then
        return nil, err
    end
    return true, self.ok, self.res
end

--- The caller stopped waiting. The call stays counted in flight while the
--- work goes on, but not past its deadline plus `linger`: then its fiber is
--- cancelled. Without a deadline it waits as long as the built-in call does.
--- Does not yield: a cancelled caller may call it (E9).
function Call:abandon()
    local until_ = self.linger_until
    if until_ == nil or self.done then
        return
    end
    local call = self
    fiber.new(function()
        local left = until_ - now()
        if left > 0 then
            pcall(fiber.sleep, left)
        end
        if not call.done then
            M.dropped.lingered = M.dropped.lingered + 1
            pcall(call.fiber.cancel, call.fiber)
        end
    end):name('std.threads.linger', {truncate = true})
end

--- Start the built-in call of a request; return the Call that waits for its
--- reply. It is not bound to the caller's context: a local timeout does not
--- end it, so it is counted in flight while the work goes on.
function M.start(builtin, group, target, name, env, packed)
    count(group, target, 1)
    local call = setmetatable({cond = fiber.cond(), done = false}, Call)
    if type(env.deadline) == 'number' then
        call.linger_until = env.deadline + M.limits.linger
    end
    local f = fiber.new(function()
        local ok, res = pcall(builtin.call, group, M.DISPATCH, {name, env, packed}, {target = target})
        count(group, target, -1)
        call.ok, call.res, call.done = ok, res, true
        call.cond:broadcast()
    end)
    f:name('std.threads.call', {truncate = true})
    call.fiber = f
    return call
end

--- Send a cancellation of request `id` to (group, target), in the
--- background: it does not yield, so a cancelled caller may call it (E9).
--- At most `max_cancels` are sent at once; one over that is dropped and
--- counted. Each is given up after `cancel_timeout`.
function M.send_cancel(builtin, group, target, id, until_)
    if state.cancels_active >= M.limits.max_cancels then
        M.dropped.cancels = M.dropped.cancels + 1
        return
    end
    state.cancels_active = state.cancels_active + 1
    local bounded = context.with_timeout(context.background(), M.limits.cancel_timeout)
    sfiber.spawn({name = 'std.threads.cancel'}, function()
        local inner = sfiber.spawn({name = 'std.threads.cancel.wire', ctx = bounded}, function()
            -- Without a known thread ('any' on 3.7) every thread gets it; the
            -- others only keep a tombstone.
            local to = (target == 'any') and 'all' or target
            return builtin.call(group, M.CANCEL, {id, until_ or box.NULL}, {target = to})
        end)
        inner:join()
        state.cancels_active = state.cancels_active - 1
    end)
end

function M.cancels_active()
    return state.cancels_active
end

-- }}}

-- {{{ the outcome at the caller

local unpack_values = M.unpack_values

-- The call's deadline passed in the thread: the TIMEOUT of this wait, with
-- what the thread saw in prev.
function M.expired_error(remote)
    local err = raise.new('TIMEOUT', 'the call ran out of time in the thread')
    if raise.is_error(remote) then
        err:set_prev(remote)
    end
    return err
end

-- The outcome of a finished wire task, in the form wait.
function M.outcome(joined_ok, pcall_ok, res)
    if not joined_ok then
        -- The wire task itself was cancelled (linger): no reply.
        return false, raise.from_lua(pcall_ok)
    end
    if not pcall_ok then
        return false, raise.from_lua(res)
    end
    local env = res and res[1] and res[1][1]
    if type(env) ~= 'table' then
        return false, raise.from_lua('std.threads: a malformed reply')
    end
    if env.ok then
        local v = unpack_values(env.values)
        return true, unpack(v, 1, v.n)
    end
    if env.expired then
        return nil, M.expired_error(env.err)
    end
    return false, env.err
end

-- }}}

return M

--- Tasks, scopes and sleep (doc/design/concurrency.md, sections 2, 5, 6).
---
--- ```lua
--- local t = fiber.spawn({name = 'fetch', ctx = ctx}, function(c) return fetch(c, 'a') end)
--- local ok, body = t:join({timeout = 5})  -- true, ... | false, err | nil, err
---
--- local ok, a, b = fiber.scope({ctx = ctx, timeout = 5}, function(scope)
---     local ta = scope:spawn(function(c) return fetch(c, 'a') end)
---     local tb = scope:spawn(function(c) return fetch(c, 'b') end)
---     local ok_a, a = ta:join()
---     local ok_b, b = tb:join()
---     if ok_a ~= true or ok_b ~= true then return nil end
---     return a, b
--- end)
--- ```
---
--- ```moonscript
--- t = fiber.spawn name: 'fetch', ctx: ctx, (c) -> fetch c, 'a'
--- ok, body = t\join timeout: 5
--- ```
---
--- The form wait (section 2): `true, ...` — the code returned `...`;
--- `false, err` — it failed or was cancelled; `nil, err` — the wait itself
--- failed (TIMEOUT, Cancelled). Unlike the built-in join, a timeout of the
--- wait cannot be taken for the task's own TimedOut.
---
--- What the built-in fiber does well (self, yield, info, top, time, clock,
--- slices) is not repeated here (0.4).
---
--- No caches (S3). Works without box.cfg (Y7).

local builtin = require('fiber')

local args = require('std.internal.args')
local class = require('std.internal.class')
local context = require('std.context')
local ctxcore = require('std.internal.ctxcore')
local module = require('std.internal.module')
local raise = require('std.internal.raise')
local wait = require('std.internal.wait')

local unpack = unpack
local now = ctxcore.now

local TOKEN = {}
local TASKS = setmetatable({}, {__mode = 'k'})
local SCOPES = setmetatable({}, {__mode = 'k'})

local SPAWN_OPTS = {name = 'string', ctx = ctxcore.check}
local SCOPE_SPAWN_OPTS = {name = 'string'}
local JOIN_OPTS = {timeout = 'duration', ctx = ctxcore.check}
local SCOPE_OPTS = {ctx = ctxcore.check, timeout = 'duration', fail_fast = 'boolean'}
local SLEEP_OPTS = {ctx = ctxcore.check}

local function fiber_cancelled()
    return not pcall(builtin.testcancel)
end

-- The body of a task's fiber. It checks for a cancellation before fn and
-- after it, then publishes the result at one point, without a yield.
local function run(st, fn)
    local r
    if ctxcore.err(st.rec) == nil and not fiber_cancelled() then
        r = args.pack(pcall(fn, st.ctx))
    end
    local cause = ctxcore.err(st.rec)
    if cause == nil and fiber_cancelled() then
        cause = raise.new('Cancelled', 'the fiber of the task was cancelled')
    end
    if cause ~= nil then
        local err = raise.new('Cancelled', ('task %s was cancelled'):format(st.name))
        err:set_prev(cause)
        st.result, st.status = {n = 2, false, err}, 'cancelled'
    elseif r[1] then
        st.result, st.status = r, 'done'
    else
        st.result, st.status = {n = 2, false, raise.from_lua(r[2])}, 'failed'
    end
    st.cause = cause
    ctxcore.detach(st.rec, st.cancel_fn)
    -- Release what is bound to the task's own context, as Go's defer cancel().
    ctxcore.cancel(st.rec, raise.new('Cancelled', ('task %s is finished'):format(st.name)))
    if st.on_finish ~= nil then
        pcall(st.on_finish, st)
    end
    st.cond:broadcast()
end

local function task_state(self, method)
    local st = TASKS[self]
    if st == nil then
        raise.misuse('Task:%s: called without a Task; use a colon', method)
    end
    return st
end

local M = {}

--- A task: a fiber with a context, whose result is kept for any number of
--- joins. Made by fiber.spawn and Scope:spawn; calling Task is a programmer
--- error. Final (M1a).
M.Task = class.define('Task', {
    final = true,
    init = function(self, token, st)
        if token ~= TOKEN then
            raise.misuse('Task cannot be called: use fiber.spawn or Scope:spawn')
        end
        TASKS[self] = st
    end,
    methods = {
        --- Wait for the task and pass its result on, in the form wait.
        ---
        --- `true, ...` — fn returned `...`, with the same number of values;
        --- `false, err` — fn failed (its error as it is; a non-box.error is
        --- LuajitError) or the task was cancelled (Cancelled, the cause in
        --- prev); `nil, err` — this wait failed: TIMEOUT or Cancelled of
        --- opts. A timeout of the join does not cancel the task. A ready
        --- result wins over an expired wait. Joining a task from its own
        --- fiber is a programmer error.
        ---
        --- Contract: yields: yes; throws: misuse, cancel; returns: wait; fails: TIMEOUT, Cancelled, dynamic; mutates: none; alloc: O(1)
        ---@param opts? { timeout?: number, ctx?: Context }
        join = function(self, opts)
            local st = task_state(self, 'join')
            local o = args.opts('Task:join', opts, JOIN_OPTS)
            if st.fiber == builtin.self() then
                raise.misuse('Task:join: a task cannot join itself')
            end
            local ok, err = wait.on(st.cond, function()
                return st.status ~= 'running'
            end, o.timeout, o.ctx and ctxcore.state(o.ctx))
            if ok == nil then
                return nil, err
            end
            return unpack(st.result, 1, st.result.n)
        end,

        --- Cancel the task: its context, and its fiber at the next yield.
        --- Does nothing if it is finished.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: O(1)
        cancel = function(self)
            local st = task_state(self, 'cancel')
            if st.status == 'running' and st.rec.err == nil then
                ctxcore.cancel(st.rec, raise.new('Cancelled', ('task %s was cancelled'):format(st.name)))
            end
        end,

        --- 'running', 'done', 'failed' or 'cancelled'.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
        status = function(self)
            return task_state(self, 'status').status
        end,

        --- The name of the task.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
        name = function(self)
            return task_state(self, 'name').name
        end,

        __tostring = function(self)
            local st = TASKS[self]
            return st and ('Task(%s, %s)'):format(st.name, st.status) or 'Task(?)'
        end,
    },
})

local function start(parent, name, fn, on_finish)
    local ctx = context.with_cancel(parent)
    local st = {
        ctx = ctx,
        rec = ctxcore.state(ctx),
        status = 'running',
        cond = builtin.cond(),
        name = name,
        on_finish = on_finish,
    }
    local f = builtin.new(run, st, fn)
    f:name(name, {truncate = true})
    st.fiber = f
    st.cancel_fn = function()
        if st.status == 'running' and f ~= builtin.self() and f:status() ~= 'dead' then
            f:cancel()
        end
    end
    ctxcore.attach(st.rec, st.cancel_fn)
    return M.Task(TOKEN, st), st
end

--- Start `fn(ctx)` in a new fiber and return its Task.
---
--- The task gets its own context, a child of `opts.ctx` (the background by
--- default). When that context is cancelled or its deadline passes, the
--- task's fiber is cancelled too, so built-in calls that know nothing of
--- contexts are bounded as well. Built on the built-in fiber.new: it does not
--- yield, but it is not transactional either — the task is not bound to a
--- commit.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param opts? { name?: string, ctx?: Context }
---@param fn fun(ctx: Context): ...
---@return Task
function M.spawn(opts, fn)
    opts, fn = args.callback_last('fiber.spawn', opts, fn)
    local o = args.opts('fiber.spawn', opts, SPAWN_OPTS)
    local task = start(o.ctx or context.background(), o.name or 'std.fiber.task', fn)
    return task
end

local function scope_state(self, method)
    local ss = SCOPES[self]
    if ss == nil then
        raise.misuse('Scope:%s: called without a Scope; use a colon', method)
    end
    return ss
end

-- What a scope learns when one of its tasks finishes. Records the first
-- failure before it cancels the siblings, so their cancellations do not hide
-- it; tells a cancellation from outside (parent, deadline) from its own.
local function scope_on_finish(ss)
    return function(st)
        if st.status == 'failed' then
            if ss.first_err == nil then
                ss.first_err = st.result[2]
                if ss.fail_fast and ss.rec.err == nil then
                    ss.cancelled_by_us = true
                    local err = raise.new('Cancelled', 'a task of the scope failed')
                    err:set_prev(ss.first_err)
                    ctxcore.cancel(ss.rec, err)
                end
            end
        elseif st.status == 'cancelled' and ss.outside_err == nil and not ss.cancelled_by_us then
            local scope_err = ss.rec.err
            if scope_err ~= nil and rawequal(st.cause, scope_err) then
                ss.outside_err = scope_err
            end
        end
    end
end

--- A scope: a context and the tasks started in it. Made by fiber.scope;
--- calling Scope is a programmer error. Final (M1a).
M.Scope = class.define('Scope', {
    final = true,
    init = function(self, token, ss)
        if token ~= TOKEN then
            raise.misuse('Scope cannot be called: use fiber.scope')
        end
        SCOPES[self] = ss
    end,
    methods = {
        --- Start `fn(ctx)` as a task of the scope. The scope waits for it.
        --- Only while the body of the scope runs; later it is a programmer
        --- error.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: self; alloc: O(1)
        ---@param opts? { name?: string }
        ---@param fn fun(ctx: Context): ...
        ---@return Task
        spawn = function(self, opts, fn)
            local ss = scope_state(self, 'spawn')
            opts, fn = args.callback_last('Scope:spawn', opts, fn)
            local o = args.opts('Scope:spawn', opts, SCOPE_SPAWN_OPTS)
            if ss.state ~= 'open' then
                raise.misuse('Scope:spawn: the scope is %s', ss.state)
            end
            local task, st = start(ss.ctx, o.name or 'std.fiber.scope.task', fn, ss.on_finish)
            ss.tasks[#ss.tasks + 1] = st
            return task
        end,

        --- The context of the scope, for the body's own waits.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
        ---@return Context
        ctx = function(self)
            return scope_state(self, 'ctx').ctx
        end,

        __tostring = function(self)
            local ss = SCOPES[self]
            return ss and ('Scope(%s, %d tasks)'):format(ss.state, #ss.tasks) or 'Scope(?)'
        end,
    },
})

local function finished(st)
    return function()
        return st.status ~= 'running'
    end
end

-- Wait for every task of the scope. If the calling fiber is cancelled it
-- cannot yield (E9): the scope's context is cancelled without a yield, the
-- tasks finish by themselves, and the cancellation is thrown on.
local function drain(ss)
    for i = 1, #ss.tasks do
        local st = ss.tasks[i]
        if st.status == 'running' then
            local ok, err = pcall(wait.on, st.cond, finished(st))
            if not ok then
                ctxcore.cancel(ss.rec, raise.new('Cancelled', 'the caller of the scope was cancelled'))
                error(err, 0)
            end
        end
    end
end

--- Run `fn(scope)` in the calling fiber; tasks started with scope:spawn do
--- not outlive the scope.
---
--- The result, in the form wait, by priority: an exception of the body is
--- thrown on after the tasks are cancelled and waited for (E8); `false, err`
--- — the error of the first task that failed (first published); `nil, err` —
--- the scope's context was cancelled from outside or its deadline passed and
--- a task was cancelled because of it; `true, ...` — what the body returned.
---
--- With `fail_fast` (the default) the first failure cancels the scope and
--- its other tasks. The body is not cancelled by force: only its waits with
--- the scope's context end early; a plain fiber.sleep in the body is not cut
--- short. After the tasks are done the scope cancels its context, so what is
--- bound to it is released. A full wait for the tasks is promised only to a
--- calling fiber that is not itself cancelled.
---
--- Contract: yields: yes; throws: misuse, callback, cancel; returns: wait; fails: TIMEOUT, Cancelled, dynamic; mutates: none; alloc: O(tasks)
---@param opts? { ctx?: Context, timeout?: number, fail_fast?: boolean }
---@param fn fun(scope: Scope): ...
function M.scope(opts, fn)
    opts, fn = args.callback_last('fiber.scope', opts, fn)
    local o = args.opts('fiber.scope', opts, SCOPE_OPTS)
    local parent = o.ctx or context.background()
    local ctx = o.timeout ~= nil and context.with_timeout(parent, o.timeout) or context.with_cancel(parent)
    local ss = {
        ctx = ctx,
        rec = ctxcore.state(ctx),
        tasks = {},
        state = 'open',
        fail_fast = o.fail_fast ~= false,
    }
    ss.on_finish = scope_on_finish(ss)
    local scope = M.Scope(TOKEN, ss)

    local r = args.pack(pcall(fn, scope))
    ss.state = 'draining'
    if not r[1] then
        ss.cancelled_by_us = true
        ctxcore.cancel(ss.rec, raise.new('Cancelled', 'the body of the scope raised'))
        drain(ss)
        ss.state = 'done'
        error(r[2], 0)
    end
    drain(ss)
    ss.state = 'done'

    local result
    if ss.first_err ~= nil then
        result = {n = 2, false, ss.first_err}
    elseif ss.outside_err ~= nil then
        result = {n = 2, nil, ss.outside_err}
    else
        result = r
    end
    ss.cancelled_by_us = true
    ctxcore.cancel(ss.rec, raise.new('Cancelled', 'the scope is done'))
    return unpack(result, 1, result.n)
end

--- Sleep `seconds`. Unlike the built-in sleep, a wakeup() of the fiber does
--- not end it early; the cancellation or the deadline of `opts.ctx` does.
---
--- Contract: yields: yes; throws: misuse, cancel; returns: value; fails: TIMEOUT, Cancelled; mutates: none; alloc: none
---@param seconds number
---@param opts? { ctx?: Context }
---@return true|nil ok
---@return box.error|nil err
function M.sleep(seconds, opts)
    if type(seconds) ~= 'number' or seconds < 0 or seconds ~= seconds then
        raise.misuse('fiber.sleep: non-negative seconds expected, got %s', type(seconds))
    end
    local o = args.opts('fiber.sleep', opts, SLEEP_OPTS)
    local rec = o.ctx and ctxcore.state(o.ctx)
    local until_ = now() + seconds
    ctxcore.watch(rec)
    while true do
        local t = now()
        if t >= until_ then
            ctxcore.unwatch(rec)
            return true
        end
        if rec ~= nil then
            local err = ctxcore.err(rec)
            if err ~= nil then
                ctxcore.unwatch(rec)
                return nil, err
            end
        end
        local wake = until_
        if rec ~= nil and rec.deadline ~= nil and rec.deadline < wake then
            wake = rec.deadline
        end
        local ok, err = pcall(builtin.sleep, wake - t)
        if not ok then
            ctxcore.unwatch(rec)
            error(err, 0)
        end
    end
end

return module.strict('std.fiber', M)

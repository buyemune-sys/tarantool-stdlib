--- The state of contexts (doc/design/concurrency.md, sections 3-5).
---
--- Internal and unstable (S5). The public Context objects of std/context.lua
--- carry no fields of their own: their state lives here, in records keyed by
--- the object, so internal modules (waits, tasks) can reach it and users
--- cannot.
---
--- A record:
---   parent     the parent's record, nil for background
---   deadline   absolute, clock.monotonic; the earlier of its own and the
---              parent's
---   owner      the record whose own deadline `deadline` is; it runs the
---              watchdog for the tasks under it
---   err        the cause, first and final: a box.error of kind Cancelled or
---              TIMEOUT, or nil
---   key, value one value of with_value
---   children   the child records, weak keys: a forgotten passive child does
---              not keep memory
---   waiters    the fibers waiting with this context right now
---   tasks      the cancel functions of the tasks bound to it
---   armed      on an owner: the tasks bound to it and its descendants
---   watchdog   on an owner: the fiber that expires it at the deadline
---   background true for the root

local clock = require('clock')
local fiber = require('fiber')

local raise = require('std.internal.raise')

local now = clock.monotonic

local STATE = setmetatable({}, {__mode = 'k'})

local M = {}

M.now = now

function M.register(ctx, rec)
    STATE[ctx] = rec
end

function M.state(ctx)
    return STATE[ctx]
end

--- The check of an option that must be a context, for args.opts.
function M.check(value)
    return STATE[value] ~= nil, 'a context'
end

function M.new_root()
    return {children = {}, waiters = {}, tasks = {}, armed = 0, background = true}
end

local cancel

-- Step one of a cancellation: record the cause on the record and all its
-- descendants, without a yield and without calling anyone's code.
local function mark(rec, err, out)
    if rec.err ~= nil then
        return
    end
    rec.err = err
    out[#out + 1] = rec
    for child in pairs(rec.children) do
        mark(child, err, out)
    end
end

local function stop_watchdog(rec)
    local wd = rec.watchdog
    rec.watchdog = nil
    if wd ~= nil and wd ~= fiber.self() and wd:status() ~= 'dead' then
        pcall(wd.cancel, wd)
    end
end

-- Step two: wake the waiters, cancel the tasks, stop the watchdogs, unlink.
-- Every call is under pcall: the built-in cancel throws the caller's own
-- cancellation after it has cancelled the target, and a cancelled initiator
-- must not cut the fan-out short. Its cancellation surfaces at its next
-- yield (E9).
local function fan_out(recs)
    for i = 1, #recs do
        local rec = recs[i]
        for f in pairs(rec.waiters) do
            if f:status() ~= 'dead' then
                pcall(f.wakeup, f)
            end
        end
        for cancel_task in pairs(rec.tasks) do
            pcall(cancel_task)
        end
        if rec.watchdog ~= nil then
            stop_watchdog(rec)
        end
        if rec.parent ~= nil then
            rec.parent.children[rec] = nil
        end
    end
end

--- Cancel `rec` and its descendants with `err`. Does nothing if it is
--- already done or is the background. Does not yield.
function cancel(rec, err)
    if rec.err ~= nil or rec.background then
        return false
    end
    local recs = {}
    mark(rec, err, recs)
    fan_out(recs)
    return true
end
M.cancel = cancel

local function expired()
    return raise.new('TIMEOUT', 'context deadline exceeded')
end

--- The cause of `rec`, or nil. The deadline is checked here, lazily.
function M.err(rec)
    local err = rec.err
    if err ~= nil then
        return err
    end
    local deadline = rec.deadline
    if deadline ~= nil and now() >= deadline then
        err = expired()
        cancel(rec.owner, err)
        if rec.err == nil then
            cancel(rec, err)
        end
        return rec.err
    end
    return nil
end

function M.new_child(parent, deadline, key, value)
    local rec = {
        parent = parent,
        children = setmetatable({}, {__mode = 'k'}),
        waiters = {},
        tasks = {},
        armed = 0,
        key = key,
        value = value,
    }
    local inherited = parent.deadline
    if deadline ~= nil and (inherited == nil or deadline < inherited) then
        rec.deadline = deadline
        rec.owner = rec
    else
        rec.deadline = inherited
        rec.owner = parent.owner
    end
    local cause = M.err(parent)
    if cause ~= nil then
        rec.err = cause
    elseif not parent.background then
        parent.children[rec] = true
    end
    return rec
end

local function start_watchdog(owner)
    local wd
    wd = fiber.new(function()
        while owner.watchdog == wd and owner.err == nil do
            local left = owner.deadline - now()
            if left <= 0 then
                owner.watchdog = nil
                cancel(owner, expired())
                return
            end
            if not pcall(fiber.sleep, left) then
                return
            end
        end
    end)
    wd:name('std.context.deadline')
    owner.watchdog = wd
end

--- Bind a task's cancel function to `rec`: it runs when `rec` is cancelled
--- or expires. Starts the watchdog of the deadline's owner if needed.
function M.attach(rec, cancel_task)
    rec.tasks[cancel_task] = true
    local owner = rec.owner
    if owner ~= nil then
        owner.armed = owner.armed + 1
        if owner.watchdog == nil and owner.err == nil then
            start_watchdog(owner)
        end
    end
end

--- Unbind a task. The watchdog stops with the last task under its owner, so
--- it does not hold the context until the deadline.
function M.detach(rec, cancel_task)
    if rec.tasks[cancel_task] == nil then
        return
    end
    rec.tasks[cancel_task] = nil
    local owner = rec.owner
    if owner ~= nil then
        owner.armed = owner.armed - 1
        if owner.armed == 0 then
            stop_watchdog(owner)
        end
    end
end

--- Register the current fiber as waiting with `rec`, and unregister it. The
--- background is never cancelled, so nobody waits with it.
function M.watch(rec)
    if rec ~= nil and not rec.background then
        rec.waiters[fiber.self()] = true
    end
end

function M.unwatch(rec)
    if rec ~= nil and not rec.background then
        rec.waiters[fiber.self()] = nil
    end
end

return M

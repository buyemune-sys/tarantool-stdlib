--- Contexts: cancellation, deadlines and request values, after Go's context
--- (doc/design/concurrency.md, section 3).
---
--- A context is passed explicitly, in `opts.ctx`; there is no implicit
--- current context. Contexts form a tree: cancelling one cancels its
--- descendants with the same cause, never its parent.
---
--- ```lua
--- local ctx = context.with_timeout(context.background(), 5)
--- local REQUEST_ID = context.Key('request_id')
--- local c2 = context.with_value(ctx, REQUEST_ID, 'r-42')
--- c2:value(REQUEST_ID)   -- 'r-42'
--- c2:err()               -- nil, then a box.error of kind Cancelled or TIMEOUT
--- conn:call('f', {}, {timeout = c2:remaining()})
--- ```
---
--- ```moonscript
--- ctx = context.with_timeout context.background!, 5
--- c2 = context.with_value ctx, REQUEST_ID, 'r-42'
--- ```
---
--- Deadlines are absolute, on clock.monotonic(), not fiber.clock(): the
--- latter is cached per event loop iteration, and polling err() in a loop
--- without a yield would not see a deadline pass. A deadline is checked
--- lazily, when asked; tasks bound to a context are cancelled at its deadline
--- by a watchdog fiber (section 5).
---
--- Contexts are made by the functions of this module; calling Context is a
--- programmer error. Keys are made by calling Key. Both classes are final.
---
--- No caches (S3). background() is one immutable object made at load.
--- Works without box.cfg (Y7).

local args = require('std.internal.args')
local class = require('std.internal.class')
local ctxcore = require('std.internal.ctxcore')
local module = require('std.internal.module')
local raise = require('std.internal.raise')

local TOKEN = {}
local KEYS = setmetatable({}, {__mode = 'k'})

local function rec_of(self, method)
    local rec = ctxcore.state(self)
    if rec == nil then
        raise.misuse('Context:%s: called without a Context; use a colon', method)
    end
    return rec
end

local function parent_rec(parent, where)
    local rec = ctxcore.state(parent)
    if rec == nil then
        raise.misuse('%s: parent context expected, got %s', where, type(parent))
    end
    return rec
end

local M = {}

M.Context = class.define('Context', {
    final = true,
    init = function(self, token, rec)
        if token ~= TOKEN then
            raise.misuse('Context cannot be called: use context.background, with_cancel, with_timeout, with_deadline or with_value')
        end
        ctxcore.register(self, rec)
    end,
    methods = {
        --- Why the context is done: nil, or a box.error of kind Cancelled
        --- (cancelled) or TIMEOUT (its deadline passed). The first cause is
        --- final.
        ---
        --- Contract: yields: no; throws: misuse; returns: lookup; fails: none; mutates: none; alloc: none, O(1) when the deadline is first seen
        err = function(self)
            return ctxcore.err(rec_of(self, 'err'))
        end,

        --- The deadline, absolute on clock.monotonic(), or nil.
        ---
        --- Contract: yields: no; throws: misuse; returns: lookup; fails: none; mutates: none; alloc: none
        deadline = function(self)
            return rec_of(self, 'deadline').deadline
        end,

        --- Seconds left until the deadline, never below 0, or nil without a
        --- deadline. A time budget for built-in APIs; it does not carry a
        --- cancellation without a deadline.
        ---
        --- Contract: yields: no; throws: misuse; returns: lookup; fails: none; mutates: none; alloc: none
        remaining = function(self)
            local deadline = rec_of(self, 'remaining').deadline
            if deadline == nil then
                return nil
            end
            local left = deadline - ctxcore.now()
            return left > 0 and left or 0
        end,

        --- The value of `key` here or in the nearest ancestor that has it,
        --- or nil.
        ---
        --- Contract: yields: no; throws: misuse; returns: lookup; fails: none; mutates: none; alloc: none
        ---@param key Key
        value = function(self, key)
            local rec = rec_of(self, 'value')
            if KEYS[key] == nil then
                raise.misuse('Context:value: a context.Key expected, got %s', type(key))
            end
            while rec ~= nil do
                if rec.key == key then
                    return rec.value
                end
                rec = rec.parent
            end
            return nil
        end,

        --- Cancel the context and its descendants. Does nothing if it is
        --- already done. The background cannot be cancelled.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: O(descendants)
        cancel = function(self)
            local rec = rec_of(self, 'cancel')
            if rec.background then
                raise.misuse('Context:cancel: the background context cannot be cancelled')
            end
            if rec.err == nil then
                ctxcore.cancel(rec, raise.new('Cancelled', 'context cancelled'))
            end
        end,

        __tostring = function(self)
            local rec = ctxcore.state(self)
            if rec == nil then
                return 'Context(?)'
            end
            if rec.background then
                return 'Context(background)'
            end
            local err = ctxcore.err(rec)
            return ('Context(%s)'):format(err and err.message or 'active')
        end,
    },
})

--- A key of a context value. Two keys are never equal, whatever their names,
--- so two modules that both call their key 'id' do not collide.
M.Key = class.define('Key', {
    final = true,
    init = function(self, name)
        if type(name) ~= 'string' or name == '' then
            raise.misuse('context.Key: name expected, got %s', type(name))
        end
        KEYS[self] = name
    end,
    methods = {
        __tostring = function(self)
            return ('context.Key(%s)'):format(KEYS[self] or '?')
        end,
    },
})

local BACKGROUND = M.Context(TOKEN, ctxcore.new_root())

--- The root context: no deadline, never cancelled.
---
--- Contract: yields: no; throws: none; returns: value; fails: none; mutates: none; alloc: none
---@return Context
function M.background()
    return BACKGROUND
end

--- A child that can be cancelled with its cancel().
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param parent Context
---@return Context
function M.with_cancel(parent)
    local prec = parent_rec(parent, 'context.with_cancel')
    return M.Context(TOKEN, ctxcore.new_child(prec))
end

--- A child whose deadline is `seconds` from now, or the parent's if earlier.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param parent Context
---@param seconds number
---@return Context
function M.with_timeout(parent, seconds)
    local prec = parent_rec(parent, 'context.with_timeout')
    if type(seconds) ~= 'number' or seconds < 0 or seconds ~= seconds then
        raise.misuse('context.with_timeout: non-negative seconds expected, got %s', type(seconds))
    end
    return M.Context(TOKEN, ctxcore.new_child(prec, ctxcore.now() + seconds))
end

--- A child whose deadline is `at` on clock.monotonic(), or the parent's if
--- earlier.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param parent Context
---@param at number
---@return Context
function M.with_deadline(parent, at)
    local prec = parent_rec(parent, 'context.with_deadline')
    if type(at) ~= 'number' or at ~= at then
        raise.misuse('context.with_deadline: a clock.monotonic() time expected, got %s', type(at))
    end
    return M.Context(TOKEN, ctxcore.new_child(prec, at))
end

--- A child that carries `value` under `key`. For request data, such as a
--- request id, not for optional arguments of functions: those go in opts.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param parent Context
---@param key Key
---@param value any not absent (D1a)
---@return Context
function M.with_value(parent, key, value)
    local prec = parent_rec(parent, 'context.with_value')
    if KEYS[key] == nil then
        raise.misuse('context.with_value: a context.Key expected, got %s', type(key))
    end
    if args.is_absent(value) then
        raise.misuse('context.with_value: a value expected')
    end
    return M.Context(TOKEN, ctxcore.new_child(prec, nil, key, value))
end

--- Whether `value` is a context.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
function M.is_context(value)
    return ctxcore.state(value) ~= nil
end

return module.strict('std.context', M)

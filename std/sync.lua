--- Synchronization of fibers (doc/design/concurrency.md, section 7).
---
--- For now: Event. Semaphore and Mutex come next.
---
--- Unlike fiber.cond, waits here have no spurious wake-ups: a `wakeup()` of
--- the waiting fiber does not end them. They take `opts.timeout` and
--- `opts.ctx` (section 4).
---
--- No caches (S3). Works without box.cfg (Y7).

local fiber = require('fiber')

local args = require('std.internal.args')
local class = require('std.internal.class')
local ctxcore = require('std.internal.ctxcore')
local module = require('std.internal.module')
local raise = require('std.internal.raise')
local wait = require('std.internal.wait')

local WAIT_OPTS = {timeout = 'duration', ctx = ctxcore.check}

local EVENTS = setmetatable({}, {__mode = 'k'})

local function event_state(self, method)
    local st = EVENTS[self]
    if st == nil then
        raise.misuse('Event:%s: called without an Event; use a colon', method)
    end
    return st
end

local M = {}

--- An event: set or not, and fibers that wait for it to be set.
---
--- `set()` wakes every fiber that was waiting at that moment, even if a
--- `clear()` came before they resumed: the event counts generations, not only
--- its level.
---
--- Final (M1a).
M.Event = class.define('Event', {
    final = true,
    init = function(self)
        EVENTS[self] = {is_set = false, generation = 0, cond = fiber.cond()}
    end,
    methods = {
        --- Set the event and wake its waiters. Does nothing if it is set.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: none
        set = function(self)
            local st = event_state(self, 'set')
            if not st.is_set then
                st.is_set = true
                st.generation = st.generation + 1
                st.cond:broadcast()
            end
        end,

        --- Clear the event.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: none
        clear = function(self)
            event_state(self, 'clear').is_set = false
        end,

        --- Whether the event is set.
        ---
        --- Contract: yields: no; throws: misuse; returns: predicate; fails: none; mutates: none; alloc: none
        is_set = function(self)
            return event_state(self, 'is_set').is_set
        end,

        --- Wait until the event is set. Returns at once if it is.
        ---
        --- Contract: yields: yes; throws: misuse, cancel; returns: value; fails: TIMEOUT, Cancelled; mutates: none; alloc: O(1)
        ---@param opts? { timeout?: number, ctx?: Context }
        ---@return true|nil ok
        ---@return box.error|nil err
        wait = function(self, opts)
            local st = event_state(self, 'wait')
            local o = args.opts('Event:wait', opts, WAIT_OPTS)
            local start = st.generation
            return wait.on(st.cond, function()
                return st.is_set or st.generation ~= start
            end, o.timeout, o.ctx and ctxcore.state(o.ctx))
        end,

        __tostring = function(self)
            local st = EVENTS[self]
            return ('Event(%s)'):format(st and (st.is_set and 'set' or 'clear') or '?')
        end,
    },
})

return module.strict('std.sync', M)

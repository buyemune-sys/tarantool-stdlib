--- The one waiting loop of the library (doc/design/concurrency.md, section 4).
---
--- Internal and unstable (S5). The protocol: check the condition; register;
--- check again without a yield; wait; after every wake-up check again. The
--- absolute deadline is taken once, so spurious wake-ups do not extend it. A
--- ready condition wins over an expired deadline or a cancelled context. On
--- every exit, the exception of a cancelled fiber included, the waiter takes
--- off its own registration without a yield.

local ctxcore = require('std.internal.ctxcore')
local raise = require('std.internal.raise')

local now = ctxcore.now

local M = {}

function M.timeout_error(timeout)
    return raise.new('TIMEOUT', ('timed out after %s seconds'):format(timeout), {timeout = timeout})
end

--- Wait on the fiber.cond `cond` until `ready()` is true.
---
--- `timeout` is nil or seconds; `rec` is nil or the record of the context.
--- Returns true, or nil and an error of kind TIMEOUT (this wait's timeout or
--- the context's deadline) or Cancelled. `ready` must not yield.
function M.on(cond, ready, timeout, rec)
    if ready() then
        return true
    end
    local deadline, own = nil, false
    if timeout ~= nil then
        deadline, own = now() + timeout, true
    end
    if rec ~= nil and rec.deadline ~= nil and (deadline == nil or rec.deadline <= deadline) then
        deadline, own = rec.deadline, false
    end
    ctxcore.watch(rec)
    while true do
        if ready() then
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
        local left
        if deadline ~= nil then
            left = deadline - now()
            if left <= 0 then
                if own then
                    ctxcore.unwatch(rec)
                    return nil, M.timeout_error(timeout)
                end
                -- The context's deadline: ctxcore.err sees it next round.
                left = 0
            end
        end
        local ok, err = pcall(cond.wait, cond, left)
        if not ok then
            ctxcore.unwatch(rec)
            error(err, 0)
        end
    end
end

return M

--- Checking arguments and options (CONVENTIONS.md: A5, A5a, A6, D1a, E7).
---
--- Internal and unstable (S5).

local ffi = require('ffi')

local raise = require('std.internal.raise')

local M = {}

--- Whether `x` is the NULL sentinel: a `void *` NULL, not Lua nil (D1a).
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
function M.is_null(x)
    return type(x) == 'cdata' and ffi.istype('void *', x) and x == nil
end

--- Whether `x` is absent in the sense of D1a: nil or the NULL sentinel.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
function M.is_absent(x)
    return type(x) == 'nil' or M.is_null(x)
end

--- Whether `x` can be called: a function, or a value whose real metatable has
--- its own __call (A5a). A hidden metatable (__metatable) does not hide it.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
function M.is_callable(x)
    if type(x) == 'function' then
        return true
    end
    local mt = debug.getmetatable(x)
    return type(mt) == 'table' and rawget(mt, '__call') ~= nil
end

--- The options and the callback of a function `f(..., opts, callback)` that
--- also takes `f(..., callback)` (A5a). If the callback slot is absent, the
--- opts slot holds the callback.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
---@return table|nil opts
---@return function callback
function M.callback_last(where, opts, callback)
    if M.is_absent(callback) then
        opts, callback = nil, opts
    end
    if not M.is_callable(callback) then
        raise.misuse('%s: callback expected, got %s', where, type(callback))
    end
    return opts, callback
end

-- The checks of option values by kind.
local CHECKS = {
    duration = function(v)
        return type(v) == 'number' and v >= 0 and v == v, 'a non-negative number'
    end,
    string = function(v)
        return type(v) == 'string', 'a string'
    end,
    boolean = function(v)
        return type(v) == 'boolean', 'a boolean'
    end,
}

--- Check `opts` against `schema` (a table of option name to kind) and return
--- it, or an empty table for absent opts (A6). An unknown option, or a value
--- of a wrong kind, is a programmer error. An absent value (D1a) is not
--- given. A kind that is a function is a custom check returning ok, what.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param where string the name of the function, for messages
---@param opts table|nil
---@param schema table<string, string|function>
---@return table
function M.opts(where, opts, schema)
    if M.is_absent(opts) then
        return {}
    end
    if type(opts) ~= 'table' then
        raise.misuse('%s: options must be a table, got %s', where, type(opts))
    end
    local out = {}
    for key, value in pairs(opts) do
        local kind = schema[key]
        if kind == nil then
            raise.misuse('%s: unknown option %s', where, tostring(key))
        end
        if not M.is_absent(value) then
            local check = type(kind) == 'function' and kind or CHECKS[kind]
            local ok, what = check(value)
            if not ok then
                raise.misuse('%s: option %s must be %s, got %s', where, key, what, type(value))
            end
            out[key] = value
        end
    end
    return out
end

--- Pack the results of a call, keeping their number (A13).
---
--- Contract: yields: no; throws: none; returns: value; fails: none; mutates: none; alloc: O(n)
function M.pack(...)
    return {n = select('#', ...), ...}
end

return M

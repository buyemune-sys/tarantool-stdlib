--- Making and raising the library's errors (CONVENTIONS.md: E1, E3, E4, E5).
---
--- Internal and unstable (S5). Errors are box.error objects of the kinds in
--- std/internal/kinds.lua. Their trace points at the nearest surviving frame
--- outside the library, found by walking the stack rather than by a fixed
--- level: tail calls inside the library would make a fixed level wrong. A
--- frame the caller lost to its own tail call cannot be recovered; the
--- nearest one that survived is reported instead.

local ffi = require('ffi')

local kinds = require('std.internal.kinds')

-- The source prefix of the library's own files: '@<dir>/std/'.
local ROOT = debug.getinfo(1, 'S').source:match('^(@.*[/\\])internal[/\\]raise%.lua$')

local function is_library(source)
    return ROOT ~= nil and source:sub(1, #ROOT) == ROOT
end

-- The level of the nearest frame outside the library, counted as
-- debug.getinfo and box.error.new count it from the function that calls
-- this one (level 1 is that function). C frames, such as pcall, are skipped.
local function user_level(from)
    local level = from
    while true do
        local info = debug.getinfo(level + 1, 'S')
        if info == nil then
            return from
        end
        if info.what ~= 'C' and not is_library(info.source) then
            return level
        end
        level = level + 1
    end
end

-- A bug of the library: an internal invariant does not hold (E10). Never
-- returned, always thrown; the trace points at the library code.
local function internal(fmt, ...)
    error(box.error.new({type = 'InternalError', reason = fmt:format(...)}, 2))
end

-- The fields of box.error.new: the kind, the reason and the payload.
local function fields(kind, reason, payload)
    local spec = kinds.LIBRARY[kind]
    if spec == nil then
        internal('std.internal.raise: unknown error kind %q', tostring(kind))
    end
    local t = {reason = reason}
    if spec.code ~= nil then
        t.code = box.error[spec.code]
    else
        t.type = kind
    end
    if payload ~= nil then
        for key, value in pairs(payload) do
            if type(key) ~= 'string' or not key:find('^[a-z][a-z0-9_]*$') or kinds.RESERVED[key] then
                internal('std.internal.raise: bad payload field %q', tostring(key))
            end
            t[key] = value
        end
    end
    return t
end

local M = {}

--- Throw an InternalError: a bug of the library, an internal invariant that
--- does not hold (E10). Never for anything a caller did.
---
--- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: none; alloc: O(1)
---@param fmt string a string.format format of the reason
---@param ... any the arguments of the format
M.internal = internal

--- Make an error of a library kind (E4) whose trace points at the user.
---
--- Contract: yields: no; throws: none; returns: value; fails: none; mutates: none; alloc: O(#payload)
---@param kind string a kind of kinds.LIBRARY
---@param reason string the message
---@param payload? table<string, any> more fields, snake_case, not reserved
---@return box.error
function M.new(kind, reason, payload)
    return box.error.new(fields(kind, reason, payload), user_level(2))
end

--- Throw an error of a library kind whose trace points at the user.
---
--- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: none; alloc: O(#payload)
---@param kind string a kind of kinds.LIBRARY
---@param fmt string a string.format format of the reason
---@param ... any the arguments of the format
function M.throw(kind, fmt, ...)
    error(box.error.new(fields(kind, fmt:format(...)), user_level(2)))
end

--- Throw a programmer error (E1): IllegalParams, as Tarantool's own
--- modules raise for bad arguments.
---
--- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: none; alloc: O(1)
---@param fmt string a string.format format of the reason
---@param ... any the arguments of the format
function M.misuse(fmt, ...)
    error(box.error.new(fields('IllegalParams', fmt:format(...)), user_level(2)))
end

--- Whether `value` is a box.error, including the `struct error *` that
--- `err.prev` gives: box.error.is is false for it (Tarantool 3.9: `err.prev`
--- is a ctype<struct error *>, box.error.is checks for struct error).
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
function M.is_error(value)
    if box.error.is(value) then
        return true
    end
    return type(value) == 'cdata' and ffi.istype('struct error *', value) and value ~= nil
end

--- What a Lua error that is not a box.error becomes (E6, E8): a CustomError
--- LuajitError without a trace. A string is kept as it is; for any other
--- value only its Lua type is used, so no __tostring of a caller's value runs
--- while an error is handled. A box.error is returned as it is.
---
--- Contract: yields: no; throws: none; returns: value; fails: none; mutates: none; alloc: O(1)
function M.from_lua(value)
    if M.is_error(value) then
        return value
    end
    local reason
    local t = type(value)
    if t == 'string' then
        reason = value
    elseif t == 'nil' or t == 'boolean' or t == 'number' then
        reason = tostring(value)
    else
        reason = 'a Lua error of type ' .. t
    end
    return box.error.new({type = 'LuajitError', reason = reason}, 0)
end

return M

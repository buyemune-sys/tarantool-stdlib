--- Making and raising the library's errors (CONVENTIONS.md: E1, E3, E4, E5).
---
--- Internal and unstable (S5). Errors are box.error objects of the kinds in
--- std/internal/kinds.lua. Their trace points at the nearest surviving frame
--- outside the library, found by walking the stack rather than by a fixed
--- level: tail calls inside the library would make a fixed level wrong. A
--- frame the caller lost to its own tail call cannot be recovered; the
--- nearest one that survived is reported instead.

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

-- The fields of box.error.new: the kind, the reason and the payload.
local function fields(kind, reason, payload)
    local spec = kinds.LIBRARY[kind]
    if spec == nil then
        error(('std.internal.raise: unknown error kind %q'):format(tostring(kind)), 3)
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
                error(('std.internal.raise: bad payload field %q'):format(tostring(key)), 3)
            end
            t[key] = value
        end
    end
    return t
end

local M = {}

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

return M

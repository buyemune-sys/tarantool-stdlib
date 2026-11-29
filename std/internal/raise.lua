--- Raising programmer errors (CONVENTIONS.md: E1, E3, E4, E5).
---
--- Internal and unstable (S5). A programmer error is thrown as a box.error
--- whose trace points at the nearest surviving frame outside the library,
--- found by walking the stack rather than by a fixed level: tail calls
--- inside the library would make a fixed level wrong. A frame the caller
--- lost to its own tail call cannot be recovered; the nearest one that
--- survived is reported instead.

-- The source prefix of the library's own files: '@<dir>/std/'.
local ROOT = debug.getinfo(1, 'S').source:match('^(@.*[/\\])internal[/\\]raise%.lua$')

-- The error types this module raises. The public registry (E4) will live in
-- std/errors.lua; until then the types are listed here.
local TYPES = {
    -- An argument of a wrong type or value, an unknown option.
    InvalidArgument = true,
    -- An attempt to extend a class that is declared final (M1a).
    NotExtensible = true,
}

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

local M = {}

--- Throw a programmer error of a registered type.
---
--- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: none; alloc: O(1) on the error path
---@param error_type string one of the types listed in TYPES
---@param fmt string a string.format format of the reason
---@param ... any the arguments of the format
function M.misuse(error_type, fmt, ...)
    if TYPES[error_type] == nil then
        error(('std.internal.raise: unknown error type %q'):format(tostring(error_type)), 2)
    end
    local reason = fmt:format(...)
    -- Level 1 of box.error.new is this function; the walk starts at its
    -- caller, which is always library code.
    error(box.error.new({type = error_type, reason = reason}, user_level(2)))
end

return M

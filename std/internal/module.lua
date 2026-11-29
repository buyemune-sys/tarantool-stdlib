--- Module tables that fail fast on a misspelled name (CONVENTIONS.md: A11).
---
--- Internal and unstable (S5). Reading a field a module does not have is an
--- error rather than nil, so `require('std.x').strp(...)` and MoonScript's
--- `import strp from require 'std.x'` fail where the typo is. Keys starting
--- with `__` read as nil: tools probe them. Existing fields are read without
--- the metatable, so nothing is slower. Writes are not guarded and nothing
--- here promises they are.

local raise = require('std.internal.raise')

local M = {}

--- Make `t` the table of module `name`: reading a missing field throws.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: t; alloc: O(1)
---@generic T: table
---@param name string the module name, as require takes it
---@param t T the table of the module's functions
---@return T t
function M.strict(name, t)
    if type(name) ~= 'string' then
        raise.misuse('InvalidArgument', 'module name expected, got %s', type(name))
    end
    if type(t) ~= 'table' then
        raise.misuse('InvalidArgument', 'module table expected, got %s', type(t))
    end
    return setmetatable(t, {
        __index = function(_, key)
            if type(key) == 'string' and key:sub(1, 2) == '__' then
                return nil
            end
            raise.misuse('InvalidArgument', 'module %s has no field %s', name, tostring(key))
        end,
    })
end

return M.strict('std.internal.module', M)

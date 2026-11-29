--- Classes in the layout MoonScript 0.8.0 generates (CONVENTIONS.md: M1, M1a, M2).
---
--- Internal and unstable (S5). Every class of the library is built here, so
--- `class X extends Y` and `super` work on them from MoonScript, and
--- `obj.__class.__name` and `moon.type(obj)` work on every object.
---
--- A class is either extensible or final (M1a). A final class refuses
--- `extends` in its `__inherited` hook, so a subclass fails where it is
--- declared. That turns down the regular `extends` of MoonScript and of this
--- helper; a table assembled by hand around a final class's `__base` is not
--- stopped.
---
--- moonc 0.8.0 does not copy a parent's metamethods into the `__base` of a
--- subclass, and Lua looks metamethods up in the metatable without `__index`,
--- so instances of a subclass would lose them. The `__inherited` hook of an
--- extensible class copies them (M2): a fixed list, checked with rawget, never
--- the structural keys. The hook is found through the class's `__index`, so it
--- runs down the whole chain, including classes declared in MoonScript. A
--- MoonScript class that declares its own `@__inherited` must call its
--- parent's.

local raise = require('std.internal.raise')
local module = require('std.internal.module')

-- The metamethods a subclass inherits (M2). `__len`, `__gc`, `__pairs` and
-- `__ipairs` are absent: LuaJIT of Tarantool does not call them for tables.
local METAMETHODS = {
    '__tostring', '__eq', '__lt', '__le', '__concat', '__call',
    '__unm', '__add', '__sub', '__mul', '__div', '__mod', '__pow',
}

local IS_METAMETHOD = {}
for i = 1, #METAMETHODS do
    IS_METAMETHOD[METAMETHODS[i]] = true
end

local SPEC_KEYS = {parent = true, final = true, init = true, methods = true}

local function is_class(value)
    return type(value) == 'table'
        and type(rawget(value, '__base')) == 'table'
        and rawget(value, '__init') ~= nil
end

local function copy_metamethods(parent, child)
    local parent_base = rawget(parent, '__base')
    local child_base = rawget(child, '__base')
    for i = 1, #METAMETHODS do
        local key = METAMETHODS[i]
        if rawget(child_base, key) == nil then
            local value = rawget(parent_base, key)
            if value ~= nil then
                rawset(child_base, key, value)
            end
        end
    end
end

local function inherited(parent, child)
    copy_metamethods(parent, child)
end

local function refuse(parent, child)
    raise.throw('NotExtensible', 'class %s is final and cannot be extended by %s',
                 tostring(rawget(parent, '__name')), tostring(rawget(child, '__name')))
end

local function empty_init()
end

-- The bases of the classes built here: their instances are the library's
-- objects. Weak keys: a class nobody holds goes away.
local LIBRARY_BASES = setmetatable({}, {__mode = 'k'})

local M = {}

--- Build a class.
---
--- `spec.methods` may hold metamethods from the list of M2 and nothing else
--- that starts with `__`. `spec.init` is the constructor, `__init`; without
--- it a subclass calls its parent's. The spec and its tables are copied, not
--- kept.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(#methods)
---@param name string the class name, `__name`
---@param spec? { parent?: table, final?: boolean, init?: fun(self: table, ...), methods?: table<string, any> }
---@return table class
function M.define(name, spec)
    if type(name) ~= 'string' or name == '' then
        raise.misuse('class name expected, got %s', type(name))
    end
    if spec == nil then
        spec = {}
    elseif type(spec) ~= 'table' then
        raise.misuse('class %s: spec table expected, got %s', name, type(spec))
    end
    for key in pairs(spec) do
        if not SPEC_KEYS[key] then
            raise.misuse('class %s: unknown spec field %s', name, tostring(key))
        end
    end

    local parent = spec.parent
    if parent ~= nil and not is_class(parent) then
        raise.misuse('class %s: parent is not a class', name)
    end
    local final = spec.final
    if final ~= nil and type(final) ~= 'boolean' then
        raise.misuse('class %s: final must be a boolean, got %s', name, type(final))
    end
    local init = spec.init
    if init ~= nil and type(init) ~= 'function' then
        raise.misuse('class %s: init must be a function, got %s', name, type(init))
    end
    local methods = spec.methods
    if methods ~= nil and type(methods) ~= 'table' then
        raise.misuse('class %s: methods must be a table, got %s', name, type(methods))
    end

    local base = {}
    if methods ~= nil then
        for key, value in pairs(methods) do
            if type(key) ~= 'string' then
                raise.misuse('class %s: method name must be a string', name)
            end
            if key:sub(1, 2) == '__' and not IS_METAMETHOD[key] then
                raise.misuse('class %s: %s is not a supported metamethod', name, key)
            end
            base[key] = value
        end
    end
    base.__index = base
    if parent ~= nil then
        setmetatable(base, rawget(parent, '__base'))
    end

    if init == nil then
        if parent ~= nil then
            init = function(self, ...)
                return parent.__init(self, ...)
            end
        else
            init = empty_init
        end
    end

    local class = setmetatable({
        __init = init,
        __base = base,
        __name = name,
        __parent = parent,
    }, {
        __index = function(class, key)
            local value = rawget(base, key)
            if value == nil then
                local up = rawget(class, '__parent')
                if up ~= nil then
                    return up[key]
                end
                return nil
            end
            return value
        end,
        __call = function(class, ...)
            local self = setmetatable({}, base)
            class.__init(self, ...)
            return self
        end,
    })
    base.__class = class
    LIBRARY_BASES[base] = true
    rawset(class, '__inherited', final and refuse or inherited)

    if parent ~= nil then
        local hook = parent.__inherited
        if hook ~= nil then
            hook(parent, class)
        end
    end
    return class
end

--- Whether `value` is a class in the layout of M1, built here or by moonc.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
---@param value any
---@return boolean
function M.is_class(value)
    return is_class(value)
end

--- Whether `value` is an object of a class built here: the library's own
--- objects (contexts, tasks, events, ...), which do not cross threads.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
---@param value any
---@return boolean
function M.is_library_object(value)
    local mt = debug.getmetatable(value)
    return mt ~= nil and LIBRARY_BASES[mt] == true
end

return module.strict('std.internal.class', M)

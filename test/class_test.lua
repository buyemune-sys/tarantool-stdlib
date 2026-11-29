local t = require('luatest')
local fiber = require('fiber')

local class = require('std.internal.class')

local g = t.group('class')

-- Run fn and return the box.error it threw.
local function catch(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'expected an error')
    t.assert(box.error.is(err), 'expected a box.error, got ' .. tostring(err))
    return err
end

-- The error points at this file, not at the library (E5).
local function assert_points_here(err)
    local file = err.trace and err.trace[1] and err.trace[1].file or ''
    t.assert_str_contains(file, 'class_test.lua')
end

g.test_layout_is_moonscript = function()
    local A = class.define('A', {methods = {hello = function() return 'hi' end}})
    t.assert_type(rawget(A, '__init'), 'function')
    t.assert_type(rawget(A, '__base'), 'table')
    t.assert_equals(rawget(A, '__name'), 'A')
    t.assert_equals(A.__base.__index, A.__base)
    t.assert_is(A.__base.__class, A)

    local a = A()
    t.assert_is(getmetatable(a), A.__base)
    t.assert_is(a.__class, A)
    t.assert_equals(a.__class.__name, 'A')
    t.assert_equals(a:hello(), 'hi')
    -- Class-level lookup reaches the base, as moonc's __index does.
    t.assert_is(A.hello, A.__base.hello)
    t.assert(class.is_class(A))
    t.assert_not(class.is_class({}))
end

g.test_init_and_super = function()
    local Base = class.define('Base', {
        init = function(self, x) self.x = x end,
        methods = {
            describe = function(self) return 'base ' .. self.x end,
        },
    })
    local Child = class.define('Child', {
        parent = Base,
        methods = {
            describe = function(self)
                return 'child of ' .. Base.__base.describe(self)
            end,
        },
    })
    local c = Child(7)
    t.assert_equals(c.x, 7, 'the parent constructor runs without an init')
    t.assert_equals(c:describe(), 'child of base 7')
    t.assert_is(Child.__parent, Base)
end

g.test_metamethods_three_generations = function()
    local G = class.define('G', {
        init = function(self, id) self.id = id end,
        methods = {
            __tostring = function(self) return 'G' .. self.id end,
            __eq = function(a, b) return a.id == b.id end,
            __add = function(a, b) return a.id + b.id end,
        },
    })
    local P = class.define('P', {
        parent = G,
        methods = {__tostring = function(self) return 'P' .. self.id end},
    })
    local C = class.define('C', {parent = P})

    -- The real operators, not obj:__tostring().
    t.assert_equals(tostring(G(1)), 'G1')
    t.assert_equals(tostring(P(1)), 'P1', 'own override wins')
    t.assert_equals(tostring(C(1)), 'P1', 'the nearest override is inherited')
    t.assert(C(2) == C(2), '__eq from the first generation')
    t.assert_not(C(2) == C(3))
    t.assert_equals(C(2) + C(3), 5)
end

g.test_final_refuses_extends = function()
    local F = class.define('F', {final = true})
    local err = catch(class.define, 'Sub', {parent = F})
    t.assert_equals(err.type, 'NotExtensible')
    t.assert_str_contains(err.message, 'class F is final')
    assert_points_here(err)
    -- A final class is still usable.
    t.assert_is(F().__class, F)
end

g.test_invalid_arguments = function()
    local cases = {
        {nil, nil, 'class name expected'},
        {'', nil, 'class name expected'},
        {'X', 1, 'spec table expected'},
        {'X', {parnet = {}}, 'unknown spec field parnet'},
        {'X', {parent = {}}, 'parent is not a class'},
        {'X', {final = 'yes'}, 'final must be a boolean'},
        {'X', {init = 1}, 'init must be a function'},
        {'X', {methods = 1}, 'methods must be a table'},
        {'X', {methods = {__len = function() return 1 end}}, '__len is not a supported metamethod'},
        {'X', {methods = {__index = {}}}, '__index is not a supported metamethod'},
    }
    for _, case in ipairs(cases) do
        local err = catch(class.define, case[1], case[2])
        t.assert_equals(err.base_type, 'IllegalParams')
        t.assert_str_contains(err.message, case[3])
        assert_points_here(err)
    end
end

g.test_spec_is_copied = function()
    local methods = {f = function() return 1 end}
    local A = class.define('A', {methods = methods})
    methods.f = function() return 2 end
    methods.g = function() end
    t.assert_equals(A().f(), 1)
    t.assert_equals(rawget(A.__base, 'g'), nil)
end

g.test_does_not_yield = function()
    local self = fiber.self()
    local csw = self:csw()
    local A = class.define('A', {methods = {__tostring = function() return 'a' end}})
    local B = class.define('B', {parent = A})
    local _ = tostring(B())
    pcall(class.define, 'C', {parent = class.define('F', {final = true})})
    t.assert_equals(self:csw(), csw)
end

g.test_module_is_strict = function()
    local err = catch(function() return class.defnie end)
    t.assert_equals(err.base_type, 'IllegalParams')
    t.assert_str_contains(err.message, 'module std.internal.class has no field defnie')
    assert_points_here(err)
    t.assert_equals(class.__serialize, nil, '__ keys read as nil')
end

-- What constructing an object of a library class costs against a plain
-- setmetatable object with the same constructor (M1: the class layout).

local harness = require('harness')
local class = require('std.internal.class')

local Point = class.define('Point', {
    init = function(self, x) self.x = x end,
    methods = {get = function(self) return self.x end},
})

local PlainBase = {get = function(self) return self.x end}
PlainBase.__index = PlainBase
local function plain_new(x)
    return setmetatable({x = x}, PlainBase)
end

-- The objects escape into a ring, or the JIT would sink the allocation and
-- there would be nothing left to measure.
local RING = 1024
local ring = table.new(RING, 0)

harness.run({
    name = 'construct an object and call a method',
    input = 'short',
    ops = 1000000,
    cases = {
        {name = 'std class', main = true, fn = function(i)
            local p = Point(i)
            ring[i % RING + 1] = p
            return p:get()
        end},
        {name = 'plain setmetatable', fn = function(i)
            local p = plain_new(i)
            ring[i % RING + 1] = p
            return p:get()
        end},
    },
})

--- Errors: a thin layer over box.error (CONVENTIONS.md: E1-E9).
---
--- The library has no error hierarchy of its own. Every error it returns or
--- throws is a plain box.error, and Tarantool's own errors pass through it
--- untouched, so `err.code == box.error.NO_SUCH_SPACE`, `err.errno` and the
--- payload fields keep working in code that knows nothing of this library.
--- Where Tarantool has a fitting error the library uses it; where it has
--- none the library makes a CustomError.
---
--- This is classification, not proof of origin. Any code can make a
--- CustomError of any type, or a real ClientError with a real code. What the
--- checks here guarantee is that they do not mistake one field for another:
---   * `box.error.is(err, kind)` ignores its second argument and is true for
---     any error; `errors.is` checks the kind;
---   * the `type` of a CustomError can be any string, `'ClientError'`
---     included, while its base_type stays CustomError; the `name` of a
---     ClientError is a payload field and can be set to anything
---     (`box.error.new{code = 3, name = 'TIMEOUT'}`), while its code cannot.
---     So base types are matched by base_type and ClientErrors by code.
---
--- Kinds. A kind names what an error is:
---   * the base type of a Tarantool error: 'IllegalParams', 'TimedOut',
---     'SystemError', 'FiberIsCancelled', ...; matched by base_type. A base
---     type unknown to this version of the library matches the same way;
---   * the symbolic name of a ClientError code, in upper case, as box.error
---     has it: 'TIMEOUT', 'NO_SUCH_SPACE'; matched by base_type ClientError
---     and the code of that name. A name box.error does not have is a
---     programmer error;
---   * the type of a CustomError: 'Cancelled', 'MyAppError'; matched only for
---     base_type CustomError, and never for a type that is the name of a
---     known Tarantool base type or is in upper case;
---   * 'LuajitError' is a deliberate union: Tarantool's own LuajitError and
---     the CustomError of that type errors.pcall makes from a Lua error that
---     is not a box.error. A remote call gives the same name to a Lua error,
---     so local and remote failures are handled alike. Any other CustomError
---     of that type matches too.
---
--- Whether the current fiber is cancelled is a question about the fiber,
--- not about an error: `errors.is(err, 'Cancelled')` is about a child task,
--- and no kind answers it for the current fiber (E9).
---
--- The kinds the library produces (E4):
---
--- | kind | what | payload |
--- |---|---|---|
--- | IllegalParams | Tarantool's own: a programmer error, a bad argument or option (E1) | per function |
--- | TIMEOUT | Tarantool's ClientError TIMEOUT: a wait ran out of time | `timeout`, seconds, where known |
--- | Cancelled | CustomError: a child task was cancelled (E9) | |
--- | TaskFailed | CustomError: a task in another fiber raised; the error is in `prev` (E8) | |
--- | NotExtensible | CustomError: a final class was extended (M1a) | |
--- | LuajitError | CustomError: a Lua error that was not a box.error (E6) | |
---
--- Payload fields are snake_case and never box.error's own: type, code,
--- message, reason, trace, prev, base_type, custom_type, name, errno.
---
--- No caches (S3). Works without box.cfg (Y7).

local fiber = require('fiber')

local kinds = require('std.internal.kinds')
local module = require('std.internal.module')
local raise = require('std.internal.raise')

local BUILTIN = kinds.BUILTIN
local is_error = box.error.is

local function is_upper(s)
    return s:find('^[A-Z][A-Z0-9_]*$') ~= nil
end

-- The codes of ClientError by symbolic name and back, from box.error.
local CODE, NAME = {}, {}
for key, value in pairs(box.error) do
    if type(key) == 'string' and type(value) == 'number' and is_upper(key) then
        CODE[key] = value
        NAME[value] = key
    end
end

local function matches(err, kind)
    local base = err.base_type
    if kind == 'LuajitError' then
        return base == 'LuajitError' or (base == 'CustomError' and err.type == 'LuajitError')
    end
    if is_upper(kind) then
        return base == 'ClientError' and err.code == CODE[kind]
    end
    if base == 'CustomError' then
        if kind == 'CustomError' then
            return true
        end
        return not BUILTIN[kind] and err.type == kind
    end
    return base == kind
end

-- What a Lua error that is not a box.error becomes (E6, E8). A string is
-- kept as it is; for any other value only its Lua type is used, so no
-- __tostring of a caller's value runs while an error is handled.
local function normalize(value)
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

local function is_callable(value)
    if type(value) == 'function' then
        return true
    end
    local mt = debug.getmetatable(value)
    return type(mt) == 'table' and rawget(mt, '__call') ~= nil
end

local function settle(ok, ...)
    -- E9: if the current fiber is cancelled, the cancellation goes on,
    -- whatever fn did: raised something else, or caught the cancellation
    -- and returned. testcancel throws it again.
    fiber.testcancel()
    if ok then
        return true, ...
    end
    local err = ...
    if not is_error(err) then
        err = normalize(err)
    end
    return false, err
end

local M = {}

--- Whether `err` is a box.error of kind `kind`.
---
--- Unlike `box.error.is(err, kind)`, the kind is checked: base types by
--- base_type, ClientErrors by code, CustomErrors by type (see the kinds
--- above).
---
--- Contract: yields: no; throws: misuse; returns: predicate; fails: none; mutates: none; alloc: none
---@param err any
---@param kind string
---@return boolean
function M.is(err, kind)
    if type(kind) ~= 'string' or kind == '' then
        raise.misuse('error kind expected, got %s', type(kind))
    end
    if is_upper(kind) and CODE[kind] == nil then
        raise.misuse('box.error has no code %s', kind)
    end
    return is_error(err) and matches(err, kind)
end

--- The kind of `err`: the k for which `errors.is(err, k)` is true, or nil if
--- `err` is not a box.error.
---
--- A ClientError is named by its code, not by its name field; a code
--- box.error does not know gives 'ClientError'. A CustomError whose type is
--- the name of a known Tarantool base type or is in upper case has kind
--- 'CustomError'. 'LuajitError' comes before that rule. `errors.is(err,
--- errors.kind(err))` is true for every box.error.
---
--- Contract: yields: no; throws: none; returns: lookup; fails: none; mutates: none; alloc: none
---@param err any
---@return string|nil
function M.kind(err)
    if not is_error(err) then
        return nil
    end
    local base = err.base_type
    if base == 'ClientError' then
        return NAME[err.code] or 'ClientError'
    end
    if base == 'CustomError' then
        local t = err.type
        if t == 'LuajitError' then
            return t
        end
        if type(t) ~= 'string' or t == '' or BUILTIN[t] or is_upper(t) then
            return 'CustomError'
        end
        return t
    end
    return base
end

--- Whether `err` is a timeout: Tarantool's TimedOut (net.box, fiber:join)
--- or ClientError TIMEOUT by code, which the library uses.
---
--- This classifies box.error objects only. A timeout an API reports as
--- `false` or `nil` (fiber.cond, fiber.channel) is not an error; the code
--- that calls such an API knows it timed out and makes a TIMEOUT itself.
---
--- Contract: yields: no; throws: none; returns: predicate; fails: none; mutates: none; alloc: none
---@param err any
---@return boolean
function M.is_timeout(err)
    if not is_error(err) then
        return false
    end
    local base = err.base_type
    return base == 'TimedOut' or (base == 'ClientError' and err.code == CODE.TIMEOUT)
end

--- Throw the error of a failed result, or return the result unchanged.
---
--- A failure is the pair of E2: a first value of type nil and a box.error.
--- Anything else, `false`, `nil` alone or `true, <box.error>` included, is
--- returned as it came, with the same number of values. For functions of
--- the forms value, lookup and found (E2).
---
--- Contract: yields: no; throws: propagated; returns: value; fails: none; mutates: none; alloc: none
---@param ... any the results of a call
---@return any ...
function M.must(...)
    local first, second = ...
    if type(first) == 'nil' and is_error(second) then
        error(second)
    end
    return ...
end

--- Call `fn(...)` and turn what it throws into a result, as pcall does.
---
--- Returns `true, ...` with every result of fn, nils included, or
--- `false, err`. A thrown box.error comes back as it was. Anything else
--- becomes a CustomError LuajitError without a trace: a string is its
--- message as it is, any other value is described by its Lua type alone, so
--- no __tostring of it runs. If the current fiber is cancelled when fn
--- returns or raises, the cancellation is thrown on instead (E9), even if fn
--- caught it.
---
--- Contract: yields: callback; throws: misuse, cancel; returns: pcall; fails: dynamic; mutates: none; alloc: O(1), more on failure
---@param fn function|table a function or a table with __call
---@param ... any its arguments
---@return boolean ok
---@return any ...
function M.pcall(fn, ...)
    if not is_callable(fn) then
        raise.misuse('function expected, got %s', type(fn))
    end
    return settle(pcall(fn, ...))
end

return module.strict('std.errors', M)

--- Channels between the Lua machines of one process: TX and application
--- threads (doc/design/threads.md, section 4). Experimental (0.7): the API
--- may change.
---
--- ```lua
--- local xchan = require('std.experimental.xchan')
--- local ch = xchan.open('jobs', {size = 1024})   -- the same channel in any thread
--- ch:put({id = 1}, {timeout = 1, ctx = ctx})     -- true | nil, TIMEOUT/Cancelled/Closed/Overflow
--- local ok, v = ch:get({timeout = 1, ctx = ctx}) -- true, v | false (closed and empty) | nil, err
--- ch:close()     -- seal it for everyone: no new puts, the rest can be read
--- ch:release()   -- let go of this handle; the channel lives on for the others
--- ```
---
--- ```moonscript
--- ch = xchan.open 'jobs', size: 1024
--- ch\put {id: 1}, timeout: 1
--- ok, v = ch\get timeout: 1
--- ```
---
--- Values are tagged, as in memcached.ipc: nil, booleans and strings cross as
--- they are, so nil stays nil and box.NULL stays box.NULL, and a string is
--- not re-encoded. Everything else (numbers, tables, cdata) is encoded with
--- msgpack in the sender's thread and decoded in the receiver's: only msgpack
--- values cross (doc/design/threads.md, section 2). Inside a table an empty
--- table arrives as an array unless it has __serialize (D4), a small
--- uint64_t arrives as a number, and nil and box.NULL are the same msgpack
--- nil. Objects of the library (contexts, tasks, channels, any class
--- instance) are refused, nested ones too.
---
--- A channel lives while a handle to it exists in any thread. When the last
--- handle is released, it is destroyed with what it holds, and the next open
--- of the name makes a new one. A handle collected by the GC is released at
--- the next call of this module in the same thread.
---
--- `size` bounds the number of messages, `max_bytes` the bytes of the queued
--- messages and of the puts waiting for room together. A put waits only for
--- the number of messages; if the bytes do not fit it fails at once with
--- Overflow. A message over `max_message` bytes is a programmer error.
---
--- Native part: std.internal_xchan, C. Its only static state is the registry
--- of channels by name, under a mutex (N9); luaopen resets nothing, so a
--- reload of the modules neither leaks nor doubles a channel, and handles
--- made before it keep working. The ABI version of the native part is
--- checked when this module loads. No caches (S3). Works without box.cfg and
--- in application threads (Y7).
---
--- Prior art: memcached.ipc of tarantool-contrib/memcached, a thread <-> TX
--- request channel; this module borrows its wakeup protocol, registry,
--- ABI check and tagged values, and keeps one MPMC queue under a mutex per
--- channel instead of SPSC rings: any number of threads put and get on a
--- channel found by name, and a message must reach whichever consumer is
--- free (native/xchan/xchan.c in the source tree).

local builtin = require('fiber')
local msgpack = require('msgpack')

local args = require('std.internal.args')
local class = require('std.internal.class')
local ctxcore = require('std.internal.ctxcore')
local module = require('std.internal.module')
local native = require('std.internal_xchan')
local raise = require('std.internal.raise')
local wait = require('std.internal.wait')

local now = ctxcore.now
local INFINITY = 100 * 365 * 86400

-- The ABI of the native part this module is written for.
local ABI = 1
if native.abi ~= ABI then
    raise.internal('std.experimental.xchan: the native part has ABI %s, %d expected: '
                   .. 'the installed std.internal_xchan does not match this module', tostring(native.abi), ABI)
end

-- Value tags.
local T_NIL, T_FALSE, T_TRUE, T_STRING, T_PACKED = 0, 1, 2, 3, 4
local EMPTY = ''

local function encode(value)
    if type(value) == 'nil' then
        return T_NIL, EMPTY
    end
    local t = type(value)
    if t == 'boolean' then
        return value and T_TRUE or T_FALSE, EMPTY
    end
    if t == 'string' then
        return T_STRING, value
    end
    local ok, data = pcall(msgpack.encode, value)
    if not ok then
        raise.misuse('Channel:put: the value cannot be encoded: %s', tostring(data))
    end
    return T_PACKED, data
end

local function decode(tag, data)
    if tag == T_STRING then
        return data
    elseif tag == T_PACKED then
        return (msgpack.decode(data))
    elseif tag == T_TRUE then
        return true
    elseif tag == T_FALSE then
        return false
    end
    return nil
end

local TOKEN = {}
local CHANNELS = setmetatable({}, {__mode = 'k'})

local function count(v)
    return type(v) == 'number' and v >= 1 and v == math.floor(v) and v < 2 ^ 52, 'a positive integer'
end

local OPEN_OPTS = {size = count, max_message = count, max_bytes = count}
local WAIT_OPTS = {timeout = 'duration', ctx = ctxcore.check}

local DEFAULTS = {size = 1024, max_message = 1024 * 1024, max_bytes = 16 * 1024 * 1024}

local function channel_state(self, method)
    local st = CHANNELS[self]
    if st == nil then
        raise.misuse('Channel:%s: called without a Channel; use a colon', method)
    end
    if st.released then
        raise.misuse('Channel:%s: the handle of channel %s is released', method, st.name)
    end
    return st
end

local function closed_error(st)
    return raise.new('Closed', ('channel %s is closed'):format(st.name), {channel = st.name})
end

-- Library objects do not cross threads: refuse them, nested ones too.
local function refuse(value, seen)
    if type(value) ~= 'table' then
        return
    end
    local mt = debug.getmetatable(value)
    if type(mt) == 'table' and rawget(mt, '__class') ~= nil then
        raise.misuse('Channel:put: an object of class %s cannot cross a channel',
                     tostring(rawget(rawget(mt, '__class'), '__name')))
    end
    if seen[value] then
        return
    end
    seen[value] = true
    for k, v in pairs(value) do
        refuse(k, seen)
        refuse(v, seen)
    end
end

-- The absolute deadline of a wait, taken once: the earlier of its timeout and
-- the context's. `own` tells whose it is.
local function plan(o)
    local rec = o.ctx and ctxcore.state(o.ctx)
    local deadline, own = nil, false
    if o.timeout ~= nil then
        deadline, own = now() + o.timeout, true
    end
    if rec ~= nil and rec.deadline ~= nil and (deadline == nil or rec.deadline <= deadline) then
        deadline, own = rec.deadline, false
    end
    return rec, deadline, own
end

-- Seconds to park, or a failure of the wait. After coio_wait returns, its 0
-- means nothing by itself: the cancellation of the fiber (E9), the cause of
-- the context and the absolute deadline are checked here, every round.
local function left_or_fail(rec, deadline, own, timeout)
    if rec ~= nil then
        local err = ctxcore.err(rec)
        if err ~= nil then
            return nil, err
        end
    end
    if deadline == nil then
        return INFINITY
    end
    local left = deadline - now()
    if left > 0 then
        return left
    end
    if own then
        return nil, wait.timeout_error(timeout)
    end
    -- The context's deadline: ctxcore.err sees it next round.
    return 0
end

local function put_loop(st, m, rec, deadline, own, timeout)
    local h = st.h
    while true do
        local s = native.put_try(h, m)
        if s == 'ok' then
            return true
        end
        if s == 'closed' then
            native.unreserve(h, m)
            return nil, closed_error(st)
        end
        local left, err = left_or_fail(rec, deadline, own, timeout)
        if left == nil then
            native.unreserve(h, m)
            return nil, err
        end
        native.wait(h, false, left)
        builtin.testcancel()
    end
end

local function get_loop(st, rec, deadline, own, timeout)
    local h = st.h
    while true do
        local s, tag, data = native.get_try(h)
        if s == 'ok' then
            return true, decode(tag, data)
        end
        if s == 'closed' then
            return false
        end
        local left, err = left_or_fail(rec, deadline, own, timeout)
        if left == nil then
            return nil, err
        end
        native.wait(h, true, left)
        builtin.testcancel()
    end
end

local M = {}

--- A handle to a channel. Made by xchan.open; calling Channel is a
--- programmer error. Final (M1a).
M.Channel = class.define('Channel', {
    final = true,
    init = function(self, token, st)
        if token ~= TOKEN then
            raise.misuse('Channel cannot be called: use xchan.open')
        end
        CHANNELS[self] = st
    end,
    methods = {
        --- Put `value`, waiting for room while the channel is full.
        ---
        --- Returns true, or nil and an error: Closed (closed, now or while
        --- waiting), Overflow (the byte budget is exhausted: at once, without
        --- waiting), TIMEOUT or Cancelled (opts). A value msgpack cannot encode
        --- or a library object in it is a programmer error. The message is
        --- copied before the wait and counted in the byte budget while it
        --- waits.
        ---
        --- Contract: yields: yes; throws: misuse, cancel; returns: value; fails: Closed, Overflow, TIMEOUT, Cancelled; mutates: none; alloc: O(#value)
        ---@param value any
        ---@param opts? { timeout?: number, ctx?: Context }
        put = function(self, value, opts)
            local st = channel_state(self, 'put')
            local o = args.opts('Channel:put', opts, WAIT_OPTS)
            refuse(value, {})
            local tag, data = encode(value)
            local status, m = native.reserve(st.h, tag, data)
            if status == 'too_large' then
                raise.misuse('Channel:put: the message is %d bytes, max_message of channel %s is %d',
                             #data, st.name, st.max_message)
            elseif status == 'closed' then
                return nil, closed_error(st)
            elseif status == 'overflow' then
                return nil, raise.new('Overflow', ('channel %s is over its byte budget'):format(st.name),
                                      {channel = st.name, max_bytes = st.max_bytes})
            end
            local rec, deadline, own = plan(o)
            ctxcore.watch(rec)
            local done, r1, r2 = pcall(put_loop, st, m, rec, deadline, own, o.timeout)
            ctxcore.unwatch(rec)
            if not done then
                native.unreserve(st.h, m)
                error(r1, 0)
            end
            return r1, r2
        end,

        --- Take the next value, waiting while the channel is empty.
        ---
        --- `true, value` — a value, nil included; `false` — the channel is
        --- closed and empty; `nil, err` — TIMEOUT or Cancelled (opts).
        ---
        --- Contract: yields: yes; throws: misuse, cancel; returns: found; fails: TIMEOUT, Cancelled; mutates: none; alloc: O(#value)
        ---@param opts? { timeout?: number, ctx?: Context }
        get = function(self, opts)
            local st = channel_state(self, 'get')
            local o = args.opts('Channel:get', opts, WAIT_OPTS)
            local rec, deadline, own = plan(o)
            ctxcore.watch(rec)
            local done, r1, r2 = pcall(get_loop, st, rec, deadline, own, o.timeout)
            ctxcore.unwatch(rec)
            if not done then
                error(r1, 0)
            end
            return r1, r2
        end,

        --- Seal the channel for every thread: puts fail with Closed, gets
        --- read what is left, then return false. Idempotent.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: none
        close = function(self)
            native.close(channel_state(self, 'close').h)
        end,

        --- Let go of this handle. The channel lives on while other handles
        --- exist. Idempotent; the handle cannot be used afterwards.
        ---
        --- Contract: yields: no; throws: misuse; returns: none; fails: none; mutates: self; alloc: none
        release = function(self)
            local st = CHANNELS[self]
            if st == nil then
                raise.misuse('Channel:release: called without a Channel; use a colon')
            end
            if not st.released then
                st.released = true
                native.release(st.h)
            end
        end,

        --- Whether the channel is closed.
        ---
        --- Contract: yields: no; throws: misuse; returns: predicate; fails: none; mutates: none; alloc: none
        is_closed = function(self)
            return (native.state(channel_state(self, 'is_closed').h))
        end,

        --- The name of the channel.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
        name = function(self)
            return channel_state(self, 'name').name
        end,

        --- The generation of the channel: a new one for every channel made
        --- under a name after the previous one was closed.
        ---
        --- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: none
        generation = function(self)
            return channel_state(self, 'generation').generation
        end,

        __tostring = function(self)
            local st = CHANNELS[self]
            if st == nil then
                return 'Channel(?)'
            end
            if st.released then
                return ('Channel(%s, released)'):format(st.name)
            end
            local closed = native.state(st.h)
            return ('Channel(%s, generation %d, %s)'):format(st.name, st.generation,
                                                             closed and 'closed' or 'open')
        end,
    },
})

--- Open the channel `name`: the live one if it exists in any thread of the
--- process, a new one otherwise. Opening a live name with other options is
--- a programmer error.
---
--- Contract: yields: no; throws: misuse; returns: value; fails: none; mutates: none; alloc: O(1)
---@param name string
---@param opts? { size?: integer, max_message?: integer, max_bytes?: integer }
---@return Channel
function M.open(name, opts)
    if type(name) ~= 'string' or name == '' then
        raise.misuse('xchan.open: channel name expected, got %s', type(name))
    end
    local o = args.opts('xchan.open', opts, OPEN_OPTS)
    local size = o.size or DEFAULTS.size
    local max_message = o.max_message or DEFAULTS.max_message
    local max_bytes = o.max_bytes or DEFAULTS.max_bytes
    if max_message > max_bytes then
        raise.misuse('xchan.open: max_message %d is over max_bytes %d', max_message, max_bytes)
    end
    local h, r1, r2, r3, r4 = native.open(name, size, max_message, max_bytes)
    if h == nil then
        if r1 == 'mismatch' then
            raise.misuse('xchan.open: channel %s is open with size %d, max_message %d, max_bytes %d',
                         name, r2, r3, r4)
        end
        error(raise.new('LuajitError', ('xchan.open: cannot make channel %s: out of memory or file descriptors'):format(name)))
    end
    return M.Channel(TOKEN, {
        h = h,
        name = name,
        generation = r1,
        max_message = max_message,
        max_bytes = max_bytes,
        released = false,
    })
end

return module.strict('std.experimental.xchan', M)

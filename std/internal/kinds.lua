--- The kinds of errors: Tarantool's own and the library's (CONVENTIONS.md: E3, E4).
---
--- Internal and unstable (S5). The public description of every kind the
--- library produces is in std/errors.lua; this table is what the code checks
--- against.

local M = {}

--- The base types of Tarantool's own errors (src of Tarantool 3.9:
--- `type_info type_<Name>`). A box.error.new with a `type` makes base_type
--- CustomError whatever the type says, so a CustomError named like one of
--- these is not taken for it. Tarantool versions may add base types; an
--- unknown one is still matched by base_type (std/errors.lua).
M.BUILTIN = {
    AccessDeniedError = true, ChannelIsClosed = true, ClientError = true,
    CollationError = true, CryptoError = true, CustomError = true,
    DecodeError = true, EncodeError = true, Exception = true,
    FiberIsCancelled = true, FiberSliceIsExceeded = true,
    FileFormatError = true, IllegalParams = true, LuajitError = true,
    OutOfMemory = true, RaftError = true, SSLError = true, SocketError = true,
    SwimError = true, SystemError = true, TimedOut = true, XlogError = true,
    XlogGapError = true,
}

--- The kinds the library produces (E4). Those with a `code` are Tarantool's
--- own errors, made with box.error[code]; the others are CustomError with
--- this type.
M.LIBRARY = {
    -- A programmer error: an argument of a wrong type or value, an unknown
    -- option (E1). Tarantool's own fiber.new raises the same.
    IllegalParams = {code = 'ILLEGAL_PARAMS'},
    -- A wait that ran out of time: ClientError TIMEOUT, code 78.
    TIMEOUT = {code = 'TIMEOUT'},
    -- A task was cancelled, or a context: what a waiter gets (E9). The
    -- cancellation of a task has its cause in prev.
    Cancelled = {},
    -- A class declared final was extended (M1a).
    NotExtensible = {},
    -- A limit of in-flight work was reached: the call was not made.
    Overloaded = {},
    -- A put to a closed channel (std.experimental.xchan).
    Closed = {},
    -- A put over the byte budget of a channel (std.experimental.xchan).
    Overflow = {},
    -- A Lua error that was not a box.error, made one by errors.pcall (E6).
    -- The name is the one a remote call gives a Lua error.
    LuajitError = {},
    -- A bug of the library: an internal invariant does not hold (E10).
    InternalError = {},
}

--- Payload fields no error may set: box.error's own.
M.RESERVED = {
    type = true, code = true, message = true, reason = true, trace = true,
    prev = true, base_type = true, custom_type = true, name = true,
    errno = true,
}

return M

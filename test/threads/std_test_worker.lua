-- Handlers the std.threads tests install into application threads (and TX).
-- Barriers go through TX: a handler marks a tag there with the built-in
-- call of the function 'test.mark' the test exports in TX.

local clock = require('clock')
local fiber = require('fiber')

local threads = require('std.threads')
local builtin = package.loaded['threads'] or require('experimental.threads')

local calls = 0

local function mark(tag)
    -- From a new fiber: the caller may be cancelled and could not yield.
    fiber.new(function()
        builtin.call('tx', 'test.mark', {tag})
    end)
end

local function thread_id()
    return builtin.info().thread_id
end

threads.export('echo', function(_, ...)
    calls = calls + 1
    return ...
end)

threads.export('nothing', function()
    calls = calls + 1
end)

threads.export('one_nil', function()
    return nil
end)

threads.export('mixed', function()
    return false, nil, box.NULL, nil
end)

threads.export('boom', function()
    error(box.error.new({type = 'Busy', reason = 'busy now', retry_after = 3}))
end)

threads.export('boom_str', function()
    error('plain', 0)
end)

threads.export('calls', function()
    return calls
end)

threads.export('whoami', function()
    return thread_id()
end)

threads.export('deadline', function(ctx)
    return ctx:deadline()
end)

-- Waits in the built-in sleep: only a cancellation of its fiber ends it.
threads.export('hang', function(_, tag)
    mark(tag .. ':started')
    local ok = pcall(fiber.sleep, 3600)
    if not ok then
        mark(tag .. ':cancelled')
    end
    return 'woke up'
end)

threads.export('sleep_long', function()
    fiber.sleep(3600)
end)

-- Works without a yield, so a reply comes late and nothing cancels it.
threads.export('busy', function(_, seconds)
    local start = clock.monotonic()
    while clock.monotonic() - start < seconds do
    end
    return 'late'
end)

-- Fast in thread 1, slow elsewhere.
threads.export('per_thread', function(_, seconds)
    local id = thread_id()
    if id ~= 1 then
        fiber.sleep(seconds)
    end
    return id
end)

return {}

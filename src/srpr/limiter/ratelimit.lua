#!lua name=ratelimit
--[[
Valkey Functions library "ratelimit": atomic rate-limiting strategies.

Each function runs atomically on the primary that owns the client's slot, so
the read-check-write sequence cannot interleave with other requests, no matter
how many application instances call it concurrently.

Common contract:
  * exactly one key (KEYS[1]); all keys of one client share a hash tag,
    e.g. rl:{<client_id>}:fw, so the library works in cluster mode;
  * the clock is the server clock (TIME), never the application clock. It is
    the clock of the primary that currently owns the slot: after a failover
    another machine's clock takes over, so server_time_ms is not guaranteed to
    be monotonic for a client and reset_ms may exceed window_ms;
  * a rejected request writes nothing: it does not consume the limit, and
    nothing is propagated to replicas or the AOF;
  * reply: {allowed (1/0), count, reset_ms, server_time_ms}, all integers.
    count is the number of requests in the window after the decision; it may
    exceed limit when the limit was lowered during a window, so callers must
    clamp remaining = max(0, limit - count). reset_ms: see each function.

Loading (on every primary, replicas receive it through replication):
  FUNCTION LOAD REPLACE "<contents of this file>"
]]

-- Server time in milliseconds. TIME is frozen at the start of the outermost
-- command: all steps of one function see the same "now", and so do all
-- FCALLs inside one MULTI/EXEC (they get the same server_time_ms).
local function server_time_ms()
  local t = server.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- Largest integer that a Lua number (a double) represents exactly.
local MAX_SAFE_INT = 2^53 - 1

-- Parses a decimal integer in range min..2^53-1. tonumber() alone is too
-- lenient (it accepts '1e3', '0x10', ' 5', '2.5'), hence the pattern check;
-- the upper bound rejects values that would silently lose precision (or
-- become inf). Returns the number, or nil and an error message.
local function parse_int(fname, name, value, min)
  local n = string.match(value, '^%d+$') and tonumber(value)
  if not n or n < min or n > MAX_SAFE_INT then
    return nil, string.format("ERR %s: %s must be an integer in range %d..2^53-1, got '%s'",
      fname, name, min, value)
  end
  return n
end

-- Validates the number of keys and arguments. Returns an error message or nil.
local function check_arity(fname, keys, args, nargs, usage)
  if #keys ~= 1 or #args ~= nargs then
    return string.format('ERR %s: expected 1 key and %d arguments (%s), got %d key(s) and %d argument(s)',
      fname, nargs, usage, #keys, #args)
  end
  return nil
end

-- window_ms must be at least 2: rl_fixed sets the TTL to window_ms - 1, and a
-- TTL of 0 would delete the key at once. The same bound applies to both
-- functions, so they accept the same configuration.
local MIN_WINDOW_MS = 2

--[[
rl_fixed: fixed window counter.
  KEYS[1] = rl:{<client_id>}:fw   (string counter with TTL)
  ARGV[1] = limit, ARGV[2] = window_ms

The window opens with the first admitted request at time start and covers
exactly window_ms milliseconds: [start, start + window_ms). When it is over,
the key is gone and the next request opens a new window.
reset_ms = ms until the window ends (start + window_ms - now), 1..window_ms. It could
be 0 only for a counter without TTL (PTTL = -1), which this function never creates.
]]
local function rl_fixed(keys, args)
  local err = check_arity('rl_fixed', keys, args, 2, 'limit, window_ms')
  if err then return server.error_reply(err) end
  local limit, window_ms
  limit, err = parse_int('rl_fixed', 'limit', args[1], 1)
  if not limit then return server.error_reply(err) end
  window_ms, err = parse_int('rl_fixed', 'window_ms', args[2], MIN_WINDOW_MS)
  if not window_ms then return server.error_reply(err) end

  local key = keys[1]
  local now_ms = server_time_ms()

  -- Check before incrementing, so a rejected request leaves the counter (and
  -- the window) untouched. GET of a missing key returns false -> count 0.
  local count = tonumber(server.call('GET', key)) or 0
  if count >= limit then
    return {0, count, server.call('PTTL', key) + 1, now_ms}
  end

  count = server.call('INCR', key)
  if count == 1 then
    -- First admitted request opens the window. Valkey treats a key as expired
    -- only when now > expire_at, so a TTL of window_ms would keep the key for
    -- window_ms + 1 distinct milliseconds; window_ms - 1 gives exactly
    -- [start, start + window_ms). For the same reason the time left until the
    -- window ends is PTTL + 1 (PTTL is 0 in the last millisecond).
    server.call('PEXPIRE', key, window_ms - 1)
  end
  return {1, count, server.call('PTTL', key) + 1, now_ms}
end

-- Milliseconds until the live entry at 0-based position offset (in admission
-- order) leaves a sliding-window ZSET. live_min is the exclusive lower score
-- bound of live entries, so expired entries still in the set are skipped.
-- Callers pass an offset below the number of live entries, so the entry
-- exists. Computed as window_ms - age, so that no intermediate value exceeds
-- 2^53 even for the largest accepted window_ms.
local function sliding_reset_ms(key, live_min, window_ms, now_ms, offset)
  local entry = server.call('ZRANGE', key, live_min, '+inf', 'BYSCORE', 'LIMIT', offset, 1, 'WITHSCORES')
  return window_ms - (now_ms - tonumber(entry[2]))
end

--[[
rl_sliding: sliding window log.
  KEYS[1] = rl:{<client_id>}:sw   (sorted set: score = admission time in ms,
                                   member = request_id)
  ARGV[1] = limit, ARGV[2] = window_ms, ARGV[3] = request_id (unique, e.g. UUID)

At any moment at most limit requests are admitted within the last window_ms,
i.e. within the half-open interval (now - window_ms, now]; an entry admitted
at time s occupies a slot for exactly [s, s + window_ms). Entries in that
interval are live, older ones have expired.

Only a new admission writes: it removes the expired entries, adds its own
entry and refreshes the TTL. A denial and a retry only read, so they modify
nothing and nothing is propagated to replicas or the AOF. Expired entries may
therefore stay in the set until the next admission, and every decision counts
live entries only. The set does not grow without bound: each admission trims
it, and the key expires window_ms after the last admission, when all of its
entries have expired.

count = number of live entries after the decision.
reset_ms:
  * deny: ms until a request would be admitted, i.e. until the live entry at
    0-based position count - limit (in admission order) leaves the window;
    only then fewer than limit live entries remain. With count == limit this
    is the oldest live entry; count > limit after the limit was lowered
    during a window;
  * allow (also a retry): ms until the oldest live entry leaves the window
    (the set may still be full afterwards).

request_id must be generated by the application server (a fresh UUID per
request), never taken from the client: a repeated request_id is treated as a
retry and allowed without consuming the limit, so a client-controlled id would
let the client bypass the limiter.

A retry is a request_id whose entry is still live. For a retry server_time_ms
is the original admission time (the entry's score), not the current time. A
request_id whose entry has expired is evaluated as a new request.
]]
local function rl_sliding(keys, args)
  local err = check_arity('rl_sliding', keys, args, 3, 'limit, window_ms, request_id')
  if err then return server.error_reply(err) end
  local limit, window_ms
  limit, err = parse_int('rl_sliding', 'limit', args[1], 1)
  if not limit then return server.error_reply(err) end
  window_ms, err = parse_int('rl_sliding', 'window_ms', args[2], MIN_WINDOW_MS)
  if not window_ms then return server.error_reply(err) end
  local request_id = args[3]
  if request_id == '' then
    return server.error_reply('ERR rl_sliding: request_id must not be empty')
  end

  local key = keys[1]
  local now_ms = server_time_ms()

  -- Entries with score <= expired_max have left the window. The exclusive
  -- bound of live entries is built with string.format: the .. operator would
  -- format the number as %.14g and lose precision for large window_ms.
  local expired_max = now_ms - window_ms
  local live_min = string.format('(%d', expired_max)
  local count = server.call('ZCOUNT', key, live_min, '+inf')

  -- Idempotent retry: the member is the request_id itself, so a request whose
  -- entry is still live (e.g. a client retry after a timeout whose first
  -- attempt did succeed) is reported as allowed again without consuming a
  -- second slot and without touching the set. It reports the original
  -- admission time, so the decision log keeps the moment the slot was
  -- actually taken.
  local admitted_ms = server.call('ZSCORE', key, request_id)
  if admitted_ms and tonumber(admitted_ms) > expired_max then
    return {1, count, sliding_reset_ms(key, live_min, window_ms, now_ms, 0), tonumber(admitted_ms)}
  end

  if count < limit then
    -- The only write path: drop the expired entries, then store this request
    -- (an expired entry of the same request_id gets a new score).
    server.call('ZREMRANGEBYSCORE', key, '-inf', expired_max)
    server.call('ZADD', key, now_ms, request_id)
    -- The newest entry leaves the window after window_ms; then the whole key
    -- is useless, so let it expire (memory cleanup for idle clients).
    server.call('PEXPIRE', key, window_ms)
    return {1, count + 1, sliding_reset_ms(key, live_min, window_ms, now_ms, 0), now_ms}
  end

  -- Rejected requests are not stored, so they do not consume the limit.
  return {0, count, sliding_reset_ms(key, live_min, window_ms, now_ms, count - limit), now_ms}
end

server.register_function('rl_fixed', rl_fixed)
server.register_function('rl_sliding', rl_sliding)

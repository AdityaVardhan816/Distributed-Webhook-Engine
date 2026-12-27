from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

_ENDPOINT_BUCKET_LUA = """
local key = KEYS[1]
local burst = tonumber(ARGV[1])
local rps = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local data = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    tokens = burst
    last_refill = now
else
    local elapsed = math.max(0, now - last_refill)
    tokens = math.min(burst, tokens + elapsed * rps)
    last_refill = now
end

local allowed = 0
local wait_sec = 0
if tokens >= 1.0 then
    tokens = tokens - 1.0
    allowed = 1
else
    wait_sec = (1.0 - tokens) / rps
end

redis.call("HSET", key, "tokens", tostring(tokens), "last_refill", tostring(last_refill))
redis.call("EXPIRE", key, math.ceil(burst / rps * 2) + 5)

return {allowed, tostring(wait_sec)}
"""


@dataclass(frozen=True)
class ThrottleDecision:
    allowed: bool
    retry_after_sec: float


class EndpointRateLimiter:
    """Per-endpoint token bucket limiter protecting workers from noisy-neighbor endpoints."""

    def __init__(self, redis_client: Any | None, key_prefix: str = "wh:rl") -> None:
        self._redis = redis_client
        self._key_prefix = key_prefix
        self._script = redis_client.register_script(_ENDPOINT_BUCKET_LUA) if redis_client else None
        self._lua_broken = False
        self._lock = asyncio.Lock()
        self._local: dict[str, tuple[float, float]] = {}

    async def acquire(self, endpoint_id: str, rps: float, burst: int) -> ThrottleDecision:
        now = time.time()
        if self._script is not None and not self._lua_broken:
            try:
                res = await self._script(
                    keys=[f"{self._key_prefix}:{endpoint_id}"],
                    args=[burst, rps, now],
                )
                return ThrottleDecision(allowed=bool(int(res[0])), retry_after_sec=float(res[1]))
            except Exception:
                self._lua_broken = True

        async with self._lock:
            tokens, last_refill = self._local.get(endpoint_id, (float(burst), now))
            elapsed = max(0.0, now - last_refill)
            tokens = min(float(burst), tokens + elapsed * rps)
            if tokens >= 1.0:
                self._local[endpoint_id] = (tokens - 1.0, now)
                return ThrottleDecision(allowed=True, retry_after_sec=0.0)
            wait_sec = (1.0 - tokens) / rps
            self._local[endpoint_id] = (tokens, now)
            return ThrottleDecision(allowed=False, retry_after_sec=wait_sec)

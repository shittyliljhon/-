from __future__ import annotations

import asyncio
import time
from typing import Optional


class TokenBucket:
    def __init__(self, rate: float, capacity: Optional[float] = None) -> None:
        self.rate = rate
        self.capacity = capacity or max(rate, 1.0)
        self.tokens = self.capacity
        self.updated_at = time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self.lock:
                await self._refill()
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                need = 1.0 - self.tokens
                wait_time = need / self.rate
            await asyncio.sleep(wait_time)

    async def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self.updated_at
        self.updated_at = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)


__all__ = ["TokenBucket"]

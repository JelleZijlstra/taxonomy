import time

import httpx


class RateLimiter:
    def __init__(self, min_interval: float) -> None:
        self.min_interval = min_interval
        self.last_time = 0.0
        self.retry_at = 0.0

    def wait(self) -> None:
        elapsed = time.time() - self.last_time
        wait_time = self.min_interval - elapsed
        if wait_time > 0:
            time.sleep(wait_time)
        self.last_time = time.time()

    def get(
        self,
        url: str,
        *,
        params: httpx.QueryParams | dict[str, str | int] | None = None,
        headers: dict[str, str] | None = None,
        follow_redirects: bool = False,
        timeout: float = 15,
    ) -> httpx.Response:
        """Throttle cache misses and pause on request limits or network failures."""
        if time.monotonic() < self.retry_at:
            raise httpx.RequestError("Provider requests are temporarily paused")
        self.wait()
        try:
            response = httpx.get(
                url,
                params=params,
                headers=headers,
                follow_redirects=follow_redirects,
                timeout=timeout,
            )
        except httpx.TransportError:
            self.retry_at = time.monotonic() + 30
            raise
        if response.status_code in {403, 429}:
            retry_after = response.headers.get("Retry-After", "")
            delay = (
                int(retry_after)
                if retry_after.isascii() and retry_after.isdecimal()
                else 60
            )
            self.retry_at = time.monotonic() + max(delay, 1)
        return response

"""HTTP the way a store hub does it: when anything goes wrong, send the same thing again.

That is safe only because the ledger is idempotent, which is exactly what the chaos run proves."""
import threading
import time

import httpx


class Gateway:
    def __init__(self, base_url: str, timeout: float = 120):
        self.client = httpx.Client(base_url=base_url, timeout=timeout,
                                   limits=httpx.Limits(max_connections=100, max_keepalive_connections=50))
        self._lock = threading.Lock()
        self.retries = 0

    def call(self, method: str, path: str, tries: int = 12, **kw) -> httpx.Response:
        """Retry on connection failures and 5xx; return any other response (4xx is the caller's)."""
        for attempt in range(tries):
            try:
                r = self.client.request(method, path, **kw)
                if r.status_code < 500:
                    return r
            except httpx.TransportError:
                pass
            with self._lock:
                self.retries += 1
            time.sleep(min(0.1 * 2 ** attempt, 2.0))
        raise RuntimeError(f"{method} {path} failed after {tries} tries")

    def get(self, path: str, **kw) -> httpx.Response:
        return self.call("GET", path, **kw)

    def post(self, path: str, **kw) -> httpx.Response:
        return self.call("POST", path, **kw)

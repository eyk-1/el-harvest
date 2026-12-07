"""Polite JSON-over-HTTP client with rate limiting and transient retries."""

from __future__ import annotations

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import random
import threading
import time
from typing import Any, Mapping

import requests


class HttpJsonClient:
    """Small sequential-use client for JSON APIs.

    Retries connection errors, timeouts, HTTP 408, 429 and 5xx responses.
    Other HTTP errors are raised immediately. A contact-bearing User-Agent is
    required so API operators can identify the client.
    """

    def __init__(
        self,
        *,
        user_agent: str,
        min_interval: float = 1.0,
        timeout: tuple[float, float] = (10.0, 60.0),
        retries: int = 4,
        max_retry_delay: float = 120.0,
        session: requests.Session | None = None,
    ) -> None:
        if not user_agent.strip():
            raise ValueError("user_agent must identify the application and include contact information")
        if min_interval < 0 or retries < 1 or max_retry_delay < 1:
            raise ValueError("invalid rate-limit or retry configuration")
        self.min_interval = min_interval
        self.timeout = timeout
        self.retries = retries
        self.max_retry_delay = max_retry_delay
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": user_agent, "Accept": "application/json"})
        self._last_request = 0.0
        self._lock = threading.Lock()

    def get_json(self, url: str, *, params: Mapping[str, Any] | None = None) -> Any:
        return self._request("GET", url, params=params)

    def post_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        data: Mapping[str, Any] | None = None,
        json: Any = None,
    ) -> Any:
        return self._request("POST", url, params=params, data=data, json=json)

    def _pace(self) -> None:
        with self._lock:
            now = time.monotonic()
            wait = self.min_interval - (now - self._last_request)
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()

    def _retry_delay(self, response: requests.Response | None, attempt: int) -> float:
        if response is not None:
            value = response.headers.get("Retry-After")
            if value:
                try:
                    return min(max(float(value), 0.0), self.max_retry_delay)
                except ValueError:
                    try:
                        when = parsedate_to_datetime(value)
                        if when.tzinfo is None:
                            when = when.replace(tzinfo=timezone.utc)
                        seconds = (when - datetime.now(timezone.utc)).total_seconds()
                        return min(max(seconds, 0.0), self.max_retry_delay)
                    except (TypeError, ValueError, OverflowError):
                        pass
        base = min(2**attempt, self.max_retry_delay)
        return min(base * random.uniform(1.0, 1.25), self.max_retry_delay)

    def _request(self, method: str, url: str, **kwargs: Any) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.retries):
            self._pace()
            response = None
            try:
                response = self.session.request(method, url, timeout=self.timeout, **kwargs)
            except requests.RequestException as exc:
                last_error = exc
                if attempt + 1 == self.retries:
                    break
                time.sleep(self._retry_delay(None, attempt))
                continue

            if response.status_code == 429 or response.status_code == 408 or response.status_code >= 500:
                last_error = requests.HTTPError(
                    f"transient HTTP {response.status_code} from {response.url}", response=response
                )
                if attempt + 1 == self.retries:
                    break
                time.sleep(self._retry_delay(response, attempt))
                continue

            response.raise_for_status()
            try:
                return response.json()
            except requests.exceptions.JSONDecodeError as exc:
                raise ValueError(f"expected a JSON response from {response.url}") from exc

        assert last_error is not None
        raise last_error

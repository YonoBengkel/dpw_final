"""Permintaan HTTP dengan timeout, retry, exponential backoff, dan penanganan rate limit."""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Callable

import requests

log = logging.getLogger(__name__)

# Status yang layak dicoba ulang: rate limit (429) dan gangguan sementara di server.
RETRY_STATUS = {429, 500, 502, 503, 504}


class SourceUnavailableError(RuntimeError):
    """Sumber tetap gagal dihubungi setelah semua percobaan."""


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 4
    base_delay: float = 2.0
    max_delay: float = 30.0
    timeout: tuple[float, float] = (10.0, 60.0)  # (connect, read) dalam detik


def backoff_delay(attempt: int, policy: RetryPolicy, retry_after: str | None = None) -> float:
    """Jeda sebelum percobaan berikutnya.

    Header Retry-After dari server dihormati bila ada. Selain itu jeda tumbuh
    eksponensial (2, 4, 8, ... detik) ditambah jitter agar klien tidak serempak.
    """
    if retry_after:
        try:
            return min(float(retry_after), policy.max_delay)
        except ValueError:
            pass
    delay = policy.base_delay * (2 ** (attempt - 1))
    return min(delay + random.uniform(0, policy.base_delay), policy.max_delay)


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    policy: RetryPolicy = RetryPolicy(),
    sleep: Callable[[float], None] = time.sleep,
    **kwargs,
) -> requests.Response:
    """Kirim permintaan; ulangi bila jaringan putus, timeout, 429, atau 5xx.

    Status 4xx lain (misalnya 404) langsung dianggap gagal karena mengulang tidak akan
    mengubah hasilnya.
    """
    last_error = "tidak diketahui"
    for attempt in range(1, policy.max_attempts + 1):
        retry_after = None
        try:
            response = session.request(method, url, timeout=policy.timeout, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = type(exc).__name__
        else:
            if response.status_code not in RETRY_STATUS:
                response.raise_for_status()
                return response
            last_error = f"HTTP {response.status_code}"
            retry_after = response.headers.get("Retry-After")
            response.close()
        if attempt == policy.max_attempts:
            break
        delay = backoff_delay(attempt, policy, retry_after)
        log.warning(
            "Percobaan %d/%d ke %s gagal (%s); coba lagi dalam %.1f detik",
            attempt,
            policy.max_attempts,
            url,
            last_error,
            delay,
        )
        sleep(delay)
    raise SourceUnavailableError(
        f"{url} gagal setelah {policy.max_attempts} percobaan ({last_error})"
    )

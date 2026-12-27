from __future__ import annotations

import random


def is_retryable_http_status(status_code: int) -> bool:
    """Retry transient 5xx, 429 rate-limits, and 408 request timeouts; fail-fast on other 4xx."""
    return status_code in (408, 429) or status_code >= 500


def parse_retry_after(header_value: str | None, max_backoff_sec: float = 30.0) -> float | None:
    """Parse numeric Retry-After header seconds, clamped safely."""
    if not header_value:
        return None
    try:
        secs = float(header_value.strip())
        if secs <= 0:
            return None
        return min(max_backoff_sec, max(0.05, secs))
    except ValueError:
        return None


def compute_next_retry_delay(
    attempt_number: int,
    base_backoff_sec: float = 0.5,
    max_backoff_sec: float = 30.0,
    retry_after_header: str | None = None,
) -> float:
    """Compute delay before next attempt honoring Retry-After or full-jitter exponential backoff."""
    explicit = parse_retry_after(retry_after_header, max_backoff_sec=max_backoff_sec)
    if explicit is not None:
        return explicit
    exp_cap = min(max_backoff_sec, base_backoff_sec * (2 ** max(0, attempt_number - 1)))
    return max(0.05, random.uniform(0.0, exp_cap))

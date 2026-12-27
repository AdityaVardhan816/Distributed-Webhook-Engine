from __future__ import annotations

from engine.worker.backoff import (
    compute_next_retry_delay,
    is_retryable_http_status,
    parse_retry_after,
)


def test_retryable_status_classification() -> None:
    assert is_retryable_http_status(500) is True
    assert is_retryable_http_status(503) is True
    assert is_retryable_http_status(429) is True
    assert is_retryable_http_status(408) is True

    # Non-retryable client bugs must fail fast to DLQ
    assert is_retryable_http_status(400) is False
    assert is_retryable_http_status(401) is False
    assert is_retryable_http_status(404) is False
    assert is_retryable_http_status(422) is False


def test_retry_after_parsing_and_clamping() -> None:
    assert parse_retry_after("2.5", max_backoff_sec=30.0) == 2.5
    assert parse_retry_after("120", max_backoff_sec=30.0) == 30.0
    assert parse_retry_after("invalid") is None
    assert compute_next_retry_delay(1, retry_after_header="1.2") == 1.2

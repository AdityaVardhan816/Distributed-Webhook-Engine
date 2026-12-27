from __future__ import annotations

import time

import pytest

from engine.security.signing import WebhookSignatureError, sign_payload, verify_webhook_signature


def test_sign_and_verify_roundtrip() -> None:
    secret = "whsec_super_secret_test_key_12345"
    body = b'{"event_id":"evt_123","amount":4900}'
    ts = int(time.time())
    hdr = sign_payload(secret, ts, body)
    assert verify_webhook_signature(secret, hdr, body, now_timestamp=ts) is True


def test_rejects_tampered_body() -> None:
    secret = "whsec_super_secret_test_key_12345"
    ts = int(time.time())
    hdr = sign_payload(secret, ts, b'{"amount":100}')
    with pytest.raises(WebhookSignatureError, match="digest mismatch"):
        verify_webhook_signature(secret, hdr, b'{"amount":99999}', now_timestamp=ts)


def test_rejects_expired_replay_window() -> None:
    secret = "whsec_super_secret_test_key_12345"
    ts = 1_700_000_000
    body = b'{"id":"1"}'
    hdr = sign_payload(secret, ts, body)
    with pytest.raises(WebhookSignatureError, match="expired"):
        verify_webhook_signature(
            secret, hdr, body, tolerance_seconds=300, now_timestamp=ts + 600
        )

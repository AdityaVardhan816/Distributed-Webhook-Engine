from __future__ import annotations

import hashlib
import hmac
import time


class WebhookSignatureError(ValueError):
    """Raised when webhook signature verification fails or timestamp exceeds tolerance."""


def sign_payload(secret: str, timestamp: int, raw_body: bytes | str) -> str:
    """Compute Stripe/Svix-style HMAC-SHA256 signature header: `t=<ts>,v1=<hex>`."""
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    signed_content = f"{timestamp}.".encode() + body_bytes
    mac = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify_webhook_signature(
    secret: str,
    signature_header: str,
    raw_body: bytes | str,
    tolerance_seconds: int = 300,
    now_timestamp: int | None = None,
) -> bool:
    """Verify HMAC-SHA256 signature in constant time and reject stale replays."""
    parts: dict[str, str] = {}
    for item in signature_header.split(","):
        if "=" not in item:
            continue
        k, v = item.strip().split("=", 1)
        parts[k] = v

    if "t" not in parts or "v1" not in parts:
        raise WebhookSignatureError("Malformed X-Webhook-Signature header")

    try:
        ts = int(parts["t"])
    except ValueError as exc:
        raise WebhookSignatureError("Invalid signature timestamp") from exc

    now = int(time.time()) if now_timestamp is None else now_timestamp
    if abs(now - ts) > tolerance_seconds:
        raise WebhookSignatureError(
            f"Signature timestamp expired (delta={abs(now - ts)}s > {tolerance_seconds}s)"
        )

    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    signed_content = f"{ts}.".encode() + body_bytes
    expected = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected, parts["v1"]):
        raise WebhookSignatureError("HMAC signature digest mismatch")
    return True

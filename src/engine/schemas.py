from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, HttpUrl


class EndpointCreateRequest(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=128)
    url: HttpUrl
    event_types: list[str] = Field(default_factory=lambda: ["*"])
    secret: str | None = Field(default=None, min_length=16, max_length=256)
    rate_limit_rps: float = Field(default=25.0, gt=0.0, le=5000.0)
    rate_limit_burst: int = Field(default=50, ge=1, le=10000)


class EndpointResponse(BaseModel):
    id: str
    tenant_id: str
    url: str
    secret: str
    event_types: list[str]
    rate_limit_rps: float
    rate_limit_burst: int
    is_active: bool
    created_at: float


class EventIngestRequest(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any]


class EventIngestResponse(BaseModel):
    event_id: str
    tenant_id: str
    event_type: str
    idempotency_key: str | None = None
    idempotent_replay: bool = False
    dispatched_task_ids: list[str]


class DeliveryAttemptResponse(BaseModel):
    id: int
    task_id: str
    attempt_number: int
    http_status: int | None
    latency_ms: float
    success: bool
    error_message: str | None
    attempted_at: float


class DeliveryTaskResponse(BaseModel):
    id: str
    event_id: str
    endpoint_id: str
    tenant_id: str
    event_type: str
    status: Literal["pending", "in_flight", "retrying", "delivered", "dead_letter"]
    attempt_count: int
    max_attempts: int
    next_attempt_at: float
    last_http_status: int | None
    last_error: str | None
    created_at: float
    delivered_at: float | None


class DLQReplayRequest(BaseModel):
    task_ids: list[str] = Field(min_length=1)


class DLQReplayResponse(BaseModel):
    replayed_count: int
    task_ids: list[str]


class EndpointRateLimitUpdateRequest(BaseModel):
    rate_limit_rps: float = Field(gt=0.0, le=5000.0)
    rate_limit_burst: int = Field(ge=1, le=10000)


class TaskDetailResponse(DeliveryTaskResponse):
    endpoint_url: str | None = None
    lease_owner: str | None = None
    lease_expires_at: float | None = None
    payload_json: str | None = None


class SignatureVerifyRequest(BaseModel):
    secret: str = Field(min_length=1, max_length=256)
    signature_header: str
    payload: str
    tolerance_seconds: int = Field(default=300, ge=1, le=86400)


class SignatureVerifyResponse(BaseModel):
    valid: bool
    timestamp: int | None = None
    expected_signature: str | None = None
    provided_signature: str | None = None
    error: str | None = None


class SandboxEnsureRequest(BaseModel):
    base_url: str | None = None
    include_throttled: bool = True

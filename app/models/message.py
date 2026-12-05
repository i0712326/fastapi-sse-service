"""Pydantic schemas for REST request validation and API responses."""

import re
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

CLIENT_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


def validate_client_id_format(value: str) -> str:
    """Validate that client_id is non-empty and contains only safe characters."""
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("client_id must not be empty or whitespace.")
    if not CLIENT_ID_PATTERN.match(cleaned):
        raise ValueError(
            "client_id must be 1-64 characters and contain only letters, "
            "numbers, hyphens (-), or underscores (_)."
        )
    return cleaned


class SendDataRequest(BaseModel):
    """Incoming payload schema for POST /api/send-data."""

    client_id: str = Field(
        ...,
        description="Unique identifier of the target connected SSE client.",
        examples=["client-001"],
    )
    data: dict[str, Any] = Field(
        ...,
        description="Arbitrary JSON object payload to forward to the client.",
        examples=[{"message": "Hello Client"}],
    )

    @field_validator("client_id")
    @classmethod
    def check_client_id(cls, value: str) -> str:
        return validate_client_id_format(value)


class SendDataResponse(BaseModel):
    """Standardized API response for POST /api/send-data."""

    status: Literal["delivered", "not_connected", "queue_full"]
    client_id: str
    message: str

"""Deterministic address normalization and SHA-256 fingerprinting (Phase 5D)."""

from __future__ import annotations

import hashlib
import re
from typing import Mapping

from app.schemas.parcelo import ParceloAddress

ADDRESS_NORMALIZATION_VERSION = 1
_WHITESPACE_RE = re.compile(r"\s+")


def normalize_address_field(value: str | None) -> str:
    """Trim, lowercase, and collapse repeated internal whitespace."""
    if value is None:
        return ""
    return _WHITESPACE_RE.sub(" ", str(value).strip().lower())


def normalize_address(
    address: ParceloAddress | Mapping[str, object] | None,
) -> dict[str, str] | None:
    """Return a normalized address dict or ``None`` if unusable (missing required fields)."""
    if address is None:
        return None
    if isinstance(address, ParceloAddress):
        raw = address.model_dump()
    else:
        raw = dict(address)

    normalized = {
        "line1": normalize_address_field(raw.get("line1")),  # type: ignore[arg-type]
        "city": normalize_address_field(raw.get("city")),  # type: ignore[arg-type]
        "postal_code": normalize_address_field(raw.get("postal_code")),  # type: ignore[arg-type]
        "country": normalize_address_field(raw.get("country")),  # type: ignore[arg-type]
    }
    if not normalized["line1"] or not normalized["city"] or not normalized["postal_code"] or not normalized["country"]:
        return None
    return normalized


def compute_address_fingerprint(
    normalized_address: Mapping[str, str],
    *,
    version: int = ADDRESS_NORMALIZATION_VERSION,
) -> str:
    """Compute a deterministic SHA-256 hex digest for a normalized address."""
    canonical = "|".join(
        [
            f"v{version}",
            normalize_address_field(normalized_address.get("line1")),
            normalize_address_field(normalized_address.get("city")),
            normalize_address_field(normalized_address.get("postal_code")),
            normalize_address_field(normalized_address.get("country")),
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

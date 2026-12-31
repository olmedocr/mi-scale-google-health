"""Canonical, validated measurement data with no Home Assistant dependency."""

from __future__ import annotations

import hashlib
import hmac
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

DEDUPLICATION_RETENTION = timedelta(seconds=90)


class MeasurementValidationError(ValueError):
    """Raised when a measurement cannot safely enter the delivery queue."""


@dataclass(frozen=True, slots=True)
class CanonicalMeasurement:
    """The immutable local record persisted before any cloud request."""

    observation_id: str
    source_id: str
    measured_at: datetime
    received_at: datetime
    utc_offset_seconds: int
    weight_kg: Decimal
    body_fat_pct: Decimal
    fingerprint: str  # Legacy 30-second bucket, for existing queue entries.
    # When present, index 0 is the capture second persisted by the queue.
    # All remaining entries are lookup-only; they must never extend the window.
    window_fingerprints: tuple[str, ...] = field(default=(), repr=False)

    def points(self) -> tuple[DeliveryPoint, DeliveryPoint]:
        """Return stable point identifiers so retries remain idempotent."""
        return (
            DeliveryPoint(
                point_id=f"msgh-{self.observation_id}-weight",
                observation_id=self.observation_id,
                metric="weight",
                measured_at=self.measured_at,
                value=self.weight_kg,
                utc_offset_seconds=self.utc_offset_seconds,
            ),
            DeliveryPoint(
                point_id=f"msgh-{self.observation_id}-body-fat",
                observation_id=self.observation_id,
                metric="body-fat",
                measured_at=self.measured_at,
                value=self.body_fat_pct,
                utc_offset_seconds=self.utc_offset_seconds,
            ),
        )


@dataclass(frozen=True, slots=True)
class DeliveryPoint:
    """A single cloud-write unit. Its payload is deliberately transport-neutral."""

    point_id: str
    observation_id: str
    metric: str
    measured_at: datetime
    value: Decimal
    utc_offset_seconds: int = 0


def create_measurement(
    *,
    source_id: str,
    measured_at: datetime,
    received_at: datetime,
    weight: Decimal | float | int | str,
    weight_unit: str,
    body_fat_pct: Decimal | float | int | str,
    fingerprint_key: bytes,
    observation_id: str | None = None,
    utc_offset_seconds: int = 0,
) -> CanonicalMeasurement:
    """Validate input, normalize units, and produce an opaque deduplication HMAC."""
    if not source_id.strip():
        raise MeasurementValidationError("source_id must not be empty")
    if len(fingerprint_key) < 32:
        raise MeasurementValidationError("fingerprint_key must contain at least 32 bytes")

    measured_at = _as_utc(measured_at, "measured_at")
    received_at = _as_utc(received_at, "received_at")
    if received_at < measured_at:
        raise MeasurementValidationError("received_at must not precede measured_at")
    if isinstance(utc_offset_seconds, bool) or not isinstance(utc_offset_seconds, int):
        raise MeasurementValidationError("utc_offset_seconds must be an integer")
    if not -64800 <= utc_offset_seconds <= 64800:
        raise MeasurementValidationError("utc_offset_seconds must be within 18 hours of UTC")

    weight_kg = _normalise_weight(weight, weight_unit)
    fat = _decimal(body_fat_pct, "body_fat_pct").quantize(Decimal("0.01"), ROUND_HALF_UP)
    _validate_range(weight_kg, Decimal("20"), Decimal("350"), "weight_kg")
    _validate_range(fat, Decimal("2"), Decimal("75"), "body_fat_pct")

    bucket = int(measured_at.timestamp()) // 30
    canonical = "|".join(
        (
            source_id.strip(),
            str(bucket),
            format(weight_kg, "f"),
        )
    )
    fingerprint = hmac.new(fingerprint_key, canonical.encode(), hashlib.sha256).hexdigest()

    # Only the current second's fingerprint is stored. Matching nearby seconds
    # in memory keeps completed rows free of capture times and measurement values.
    second = int(measured_at.timestamp())
    window = int(DEDUPLICATION_RETENTION.total_seconds())
    prefix = f"v2|{source_id.strip()}|{weight_kg:f}|{fat:f}|".encode()
    offsets = (0, *range(1, window), *range(1 - window, 0))
    window_fingerprints = tuple(
        hmac.digest(fingerprint_key, prefix + str(second + offset).encode(), "sha256").hex()
        for offset in offsets
    )

    return CanonicalMeasurement(
        observation_id=observation_id or uuid.uuid4().hex,
        source_id=source_id.strip(),
        measured_at=measured_at,
        received_at=received_at,
        utc_offset_seconds=utc_offset_seconds,
        weight_kg=weight_kg,
        body_fat_pct=fat,
        fingerprint=fingerprint,
        window_fingerprints=window_fingerprints,
    )


def _as_utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise MeasurementValidationError(f"{name} must include a timezone")
    return value.astimezone(UTC)


def _decimal(value: Decimal | float | int | str, name: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as err:
        raise MeasurementValidationError(f"{name} must be numeric") from err
    if not result.is_finite():
        raise MeasurementValidationError(f"{name} must be finite")
    return result


def _normalise_weight(value: Decimal | float | int | str, unit: str) -> Decimal:
    raw = _decimal(value, "weight")
    factors = {"kg": Decimal("1"), "g": Decimal("0.001"), "lb": Decimal("0.45359237")}
    try:
        factor = factors[unit.lower()]
    except KeyError as err:
        raise MeasurementValidationError("weight_unit must be kg, g, or lb") from err
    return (raw * factor).quantize(Decimal("0.001"), ROUND_HALF_UP)


def _validate_range(value: Decimal, minimum: Decimal, maximum: Decimal, name: str) -> None:
    if not minimum <= value <= maximum:
        raise MeasurementValidationError(f"{name} must be between {minimum} and {maximum}")

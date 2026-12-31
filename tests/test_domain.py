import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from custom_components.mi_scale_google_health.core.domain import (
    MeasurementValidationError,
    create_measurement,
)

from .helpers import KEY, MEASURED_AT, measurement


class DomainTests(unittest.TestCase):
    def test_normalises_weight_and_preserves_original_timestamp(self) -> None:
        item = create_measurement(
            source_id="scale-opaque-id",
            measured_at=datetime(2026, 7, 11, 9, 30, tzinfo=UTC),
            received_at=datetime(2026, 7, 11, 9, 30, 2, tzinfo=UTC),
            weight="168.4301",
            weight_unit="lb",
            body_fat_pct="18.246",
            fingerprint_key=KEY,
            observation_id="b" * 32,
            utc_offset_seconds=7200,
        )
        self.assertEqual(item.weight_kg, Decimal("76.399"))
        self.assertEqual(item.body_fat_pct, Decimal("18.25"))
        self.assertEqual(item.measured_at, datetime(2026, 7, 11, 9, 30, tzinfo=UTC))
        self.assertEqual(item.utc_offset_seconds, 7200)
        self.assertEqual(item.points()[0].utc_offset_seconds, 7200)
        self.assertEqual(item.points()[0].measured_at, datetime(2026, 7, 11, 9, 30, tzinfo=UTC))

    def test_fingerprint_is_stable_within_broadcast_bucket(self) -> None:
        first = measurement()
        second = measurement(observation_id="c" * 32, measured_at=MEASURED_AT.replace(second=20))
        self.assertEqual(first.fingerprint, second.fingerprint)
        self.assertNotEqual(first.observation_id, second.observation_id)

    def test_window_starts_with_the_capture_second(self) -> None:
        item = measurement()
        window = item.window_fingerprints
        self.assertEqual(len(window), 179)
        self.assertNotIn("window_fingerprints", repr(item))
        self.assertNotIn(window[0], repr(item))

        # Only the capture second belongs to both extreme neighbours' windows.
        for offset in (-89, 89):
            neighbour = measurement(measured_at=MEASURED_AT + timedelta(seconds=offset))
            self.assertIn(window[0], neighbour.window_fingerprints)

    def test_window_includes_normalised_body_fat(self) -> None:
        item = measurement()
        changed = create_measurement(
            source_id=item.source_id,
            weight=item.weight_kg,
            weight_unit="kg",
            body_fat_pct=item.body_fat_pct + Decimal("0.01"),
            measured_at=item.measured_at,
            received_at=item.received_at,
            fingerprint_key=KEY,
        )
        self.assertEqual(item.fingerprint, changed.fingerprint)
        self.assertTrue(set(item.window_fingerprints).isdisjoint(changed.window_fingerprints))

    def test_rejects_unzoned_time_and_unrealistic_values(self) -> None:
        with self.assertRaises(MeasurementValidationError):
            create_measurement(
                source_id="scale",
                measured_at=datetime(2026, 7, 11, 7, 30),
                received_at=MEASURED_AT,
                weight="76.4",
                weight_unit="kg",
                body_fat_pct="18.2",
                fingerprint_key=KEY,
            )
        with self.assertRaises(MeasurementValidationError):
            create_measurement(
                source_id="scale",
                measured_at=MEASURED_AT,
                received_at=MEASURED_AT,
                weight="76.4",
                weight_unit="kg",
                body_fat_pct="18.2",
                fingerprint_key=KEY,
                utc_offset_seconds=64801,
            )
        with self.assertRaises(MeasurementValidationError):
            create_measurement(
                source_id="scale",
                measured_at=MEASURED_AT,
                received_at=MEASURED_AT,
                weight="76.4",
                weight_unit="kg",
                body_fat_pct="99",
                fingerprint_key=KEY,
            )

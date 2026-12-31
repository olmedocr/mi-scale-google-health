import os
import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

from custom_components.mi_scale_google_health.core.domain import create_measurement
from custom_components.mi_scale_google_health.core.queue import PersistentQueue

from .helpers import KEY, MEASURED_AT, measurement


class QueueTests(unittest.TestCase):
    def test_retransmission_crossing_a_bucket_survives_restart_and_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "queue.sqlite3"
            start = MEASURED_AT.replace(second=29)
            first = measurement(measured_at=start)
            echo = measurement(observation_id="b" * 32, measured_at=start + timedelta(seconds=2))
            queue = PersistentQueue(path)
            self.assertTrue(queue.enqueue(first))
            self.assertFalse(PersistentQueue(path).enqueue(echo))
            now = datetime.now(UTC)
            for point in first.points():
                queue.mark_sent(point.point_id, now)
            self.assertFalse(PersistentQueue(path).enqueue(echo))
            self.assertEqual(queue.due(now), [])

    def test_window_is_symmetric_and_rejections_do_not_extend_it(self) -> None:
        for sent in (False, True):
            with self.subTest(sent=sent), tempfile.TemporaryDirectory() as temp_dir:
                path = Path(temp_dir) / "queue.sqlite3"
                first = measurement()
                queue = PersistentQueue(path)
                self.assertTrue(queue.enqueue(first))
                if sent:
                    now = datetime.now(UTC)
                    for point in first.points():
                        queue.mark_sent(point.point_id, now)
                    queue = PersistentQueue(path)
                    self.assertEqual(queue.due(now), [])

                for seconds, accepted in [(-89, False), (89, False), (-90, True), (90, True)]:
                    with self.subTest(seconds=seconds):
                        item = measurement(
                            observation_id=str(seconds),
                            measured_at=MEASURED_AT + timedelta(seconds=seconds),
                        )
                        self.assertEqual(queue.enqueue(item), accepted)

    def test_same_time_with_different_source_or_values_is_independent(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            queue = PersistentQueue(Path(temp_dir) / "queue.sqlite3")
            self.assertTrue(queue.enqueue(measurement()))
            for source, weight, fat in [
                ("other", "76.4", "18.2"),
                ("scale-opaque-id", "76.5", "18.2"),
                ("scale-opaque-id", "76.4", "18.3"),
            ]:
                item = create_measurement(
                    source_id=source,
                    weight=weight,
                    weight_unit="kg",
                    body_fat_pct=fat,
                    measured_at=MEASURED_AT,
                    received_at=MEASURED_AT,
                    fingerprint_key=KEY,
                )
                self.assertTrue(queue.enqueue(item))
            self.assertEqual(len(queue.due(MEASURED_AT)), 8)

    def test_debug_logs_are_redacted(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            queue = PersistentQueue(Path(temp_dir) / "queue.sqlite3")
            item = measurement()

            with self.assertLogs(
                "custom_components.mi_scale_google_health.core.queue", level="DEBUG"
            ) as logs:
                self.assertTrue(queue.enqueue(item))
                queue.due(MEASURED_AT)

            output = "\n".join(logs.output)
            self.assertIn("Queue enqueue completed: accepted=true points=2", output)
            self.assertNotIn("76.4", output)
            self.assertNotIn("18.2", output)
            self.assertNotIn(item.observation_id, output)

    def test_purges_verified_values_and_keeps_a_90_second_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "data" / "queue.sqlite3"
            queue = PersistentQueue(path)
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
            self.assertEqual(os.stat(path.parent).st_mode & 0o777, 0o700)
            now = datetime.now(UTC)
            item = measurement(measured_at=now, utc_offset_seconds=7200)
            self.assertTrue(queue.enqueue(item))

            weight, body_fat = item.points()
            queue.mark_sent(weight.point_id, now)
            self.assertEqual(queue.state_for(weight.point_id), ("sent", 0, None))
            queue.mark_sent(body_fat.point_id, now)

            self.assertEqual(queue.due(now), [])
            with self.assertRaises(KeyError):
                queue.state_for(weight.point_id)
            self.assertFalse(queue.enqueue(measurement(observation_id="b" * 32, measured_at=now)))

            queue.purge_expired(now + timedelta(seconds=91))
            self.assertTrue(queue.enqueue(measurement(observation_id="c" * 32, measured_at=now)))

    def test_migrates_v015_queue_and_compacts_completed_values(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "legacy.sqlite3"
            item = measurement()
            weight, body_fat = item.points()
            with sqlite3.connect(path) as connection:
                connection.executescript(
                    """
                    CREATE TABLE observations (
                        observation_id TEXT PRIMARY KEY,
                        source_id TEXT NOT NULL,
                        fingerprint TEXT NOT NULL UNIQUE,
                        measured_at TEXT NOT NULL,
                        received_at TEXT NOT NULL,
                        weight_kg TEXT NOT NULL,
                        body_fat_pct TEXT NOT NULL,
                        impedance_ohms TEXT
                    );
                    CREATE TABLE delivery_points (
                        point_id TEXT PRIMARY KEY,
                        observation_id TEXT NOT NULL,
                        metric TEXT NOT NULL CHECK(metric IN ('weight', 'body-fat')),
                        state TEXT NOT NULL CHECK(state IN (
                            'pending', 'retry_wait', 'sent', 'failed_terminal'
                        )),
                        attempts INTEGER NOT NULL,
                        next_attempt_at TEXT NOT NULL,
                        last_error TEXT
                    );
                    CREATE INDEX delivery_points_due ON delivery_points(state, next_attempt_at);
                    """
                )
                connection.execute(
                    """
                    INSERT INTO observations VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item.observation_id,
                        item.source_id,
                        item.fingerprint,
                        item.measured_at.isoformat(),
                        item.received_at.isoformat(),
                        str(item.weight_kg),
                        str(item.body_fat_pct),
                        None,
                    ),
                )
                for point in (weight, body_fat):
                    connection.execute(
                        "INSERT INTO delivery_points VALUES (?, ?, ?, 'sent', 0, ?, NULL)",
                        (
                            point.point_id,
                            item.observation_id,
                            point.metric,
                            item.received_at.isoformat(),
                        ),
                    )

            queue = PersistentQueue(path)
            self.assertFalse(queue.enqueue(measurement(observation_id="b" * 32)))
            with sqlite3.connect(path) as connection:
                columns = {row[1] for row in connection.execute("PRAGMA table_info(observations)")}
                count = connection.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
            self.assertIn("utc_offset_seconds", columns)
            self.assertEqual(count, 0)

    def test_reauth_pending_is_not_due_until_resumed(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            queue = PersistentQueue(Path(temp_dir) / "queue.sqlite3")
            item = measurement()
            weight, _ = item.points()
            queue.enqueue(item)
            queue.mark_reauth_pending(weight.point_id)

            due_point_ids = [queued.point.point_id for queued in queue.due(MEASURED_AT)]
            self.assertNotIn(weight.point_id, due_point_ids)
            self.assertEqual(queue.resume_reauth_pending(MEASURED_AT), 1)
            due_point_ids = [queued.point.point_id for queued in queue.due(MEASURED_AT)]
            self.assertIn(weight.point_id, due_point_ids)

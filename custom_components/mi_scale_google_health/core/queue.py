"""Durable delivery queue with short-lived, value-free deduplication records."""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from .domain import DEDUPLICATION_RETENTION, CanonicalMeasurement, DeliveryPoint

_LOGGER = logging.getLogger(__name__)

_DUE_STATES = ("pending", "retry_wait", "verification_pending")
_POINT_STATES = (
    "pending",
    "retry_wait",
    "verification_pending",
    "reauth_pending",
    "sent",
    "failed_terminal",
)


@dataclass(frozen=True, slots=True)
class QueuedPoint:
    point: DeliveryPoint
    state: str
    attempts: int
    next_attempt_at: datetime


class PersistentQueue:
    """Persist health values only until both cloud points have been verified."""

    def __init__(self, database_path: Path) -> None:
        self._path = database_path
        self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self._path.parent, 0o700)
        self._create_schema()
        self.purge_expired(datetime.now(UTC))
        os.chmod(self._path, 0o600)

    def enqueue(self, measurement: CanonicalMeasurement) -> bool:
        """Store a measurement before delivery; false means it is within the dedup window."""
        now = datetime.now(UTC)
        points = measurement.points()
        _LOGGER.debug("Queue enqueue started: points=%d", len(points))
        with self._connection() as connection:
            self._purge_expired(connection, now)
            candidates = (*measurement.window_fingerprints, measurement.fingerprint)
            placeholders = ",".join("?" for _ in candidates)
            if connection.execute(
                f"SELECT 1 FROM observations WHERE fingerprint IN ({placeholders}) "
                f"UNION ALL SELECT 1 FROM dedup_fingerprints WHERE fingerprint IN ({placeholders}) "
                "LIMIT 1",
                candidates + candidates,
            ).fetchone():
                _LOGGER.debug("Queue enqueue skipped: reason=deduplicated")
                return False
            try:
                connection.execute(
                    """
                    INSERT INTO observations (
                        observation_id, source_id, fingerprint, measured_at, received_at,
                        utc_offset_seconds, weight_kg, body_fat_pct, impedance_ohms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        measurement.observation_id,
                        measurement.source_id,
                        candidates[0],
                        _encode_time(measurement.measured_at),
                        _encode_time(measurement.received_at),
                        measurement.utc_offset_seconds,
                        format(measurement.weight_kg, "f"),
                        format(measurement.body_fat_pct, "f"),
                    ),
                )
            except sqlite3.IntegrityError:
                _LOGGER.debug("Queue enqueue skipped: reason=integrity_conflict")
                return False

            for point in points:
                connection.execute(
                    """
                    INSERT INTO delivery_points (
                        point_id, observation_id, metric, state, attempts,
                        next_attempt_at, last_error
                    ) VALUES (?, ?, ?, 'pending', 0, ?, NULL)
                    """,
                    (
                        point.point_id,
                        point.observation_id,
                        point.metric,
                        _encode_time(measurement.received_at),
                    ),
                )
        _LOGGER.debug("Queue enqueue completed: accepted=true points=%d", len(points))
        return True

    def due(self, now: datetime) -> list[QueuedPoint]:
        """Return delivery or verification work in deterministic order."""
        now = _normalise_time(now)
        placeholders = ", ".join("?" for _ in _DUE_STATES)
        with self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT p.point_id, p.observation_id, p.metric, p.state, p.attempts,
                       p.next_attempt_at, o.measured_at, o.weight_kg, o.body_fat_pct,
                       o.utc_offset_seconds
                FROM delivery_points AS p
                JOIN observations AS o ON o.observation_id = p.observation_id
                WHERE p.state IN ({placeholders}) AND p.next_attempt_at <= ?
                ORDER BY p.next_attempt_at, p.point_id
                """,
                (*_DUE_STATES, _encode_time(now)),
            ).fetchall()
        queued = [_queued_point_from_row(row) for row in rows]
        state_counts: dict[str, int] = {}
        for item in queued:
            state_counts[item.state] = state_counts.get(item.state, 0) + 1
        _LOGGER.debug(
            "Queue due query returned: points=%d states=%s",
            len(queued),
            ",".join(f"{state}={count}" for state, count in sorted(state_counts.items()))
            or "none",
        )
        return queued

    def mark_sent(self, point_id: str, now: datetime) -> None:
        """Mark one verified point and purge values after both points are verified."""
        now = _normalise_time(now)
        with self._connection() as connection:
            row = connection.execute(
                "SELECT observation_id, metric FROM delivery_points WHERE point_id = ?", (point_id,)
            ).fetchone()
            if row is None:
                _LOGGER.debug("Queue mark_sent ignored: point_present=false")
                return
            observation_id = str(row[0])
            metric = str(row[1])
            connection.execute(
                "UPDATE delivery_points SET state = 'sent', last_error = NULL WHERE point_id = ?",
                (point_id,),
            )
            remaining = connection.execute(
                "SELECT COUNT(*) FROM delivery_points WHERE observation_id = ? AND state != 'sent'",
                (observation_id,),
            ).fetchone()
            remaining_count = None if remaining is None else int(remaining[0])
            if remaining_count is None or remaining_count != 0:
                _LOGGER.debug(
                    "Queue mark_sent completed: metric=%s remaining_points=%s "
                    "values_purged=false",
                    metric,
                    remaining_count,
                )
                return
            fingerprint_row = connection.execute(
                "SELECT fingerprint FROM observations WHERE observation_id = ?", (observation_id,)
            ).fetchone()
            if fingerprint_row is None:
                _LOGGER.debug(
                    "Queue mark_sent stopped before purge: metric=%s reason=observation_missing",
                    metric,
                )
                return
            connection.execute(
                """
                INSERT INTO dedup_fingerprints (fingerprint, expires_at)
                VALUES (?, ?)
                ON CONFLICT(fingerprint) DO UPDATE SET expires_at = excluded.expires_at
                """,
                (str(fingerprint_row[0]), _encode_time(now + DEDUPLICATION_RETENTION)),
            )
            connection.execute(
                "DELETE FROM observations WHERE observation_id = ?",
                (observation_id,),
            )
            _LOGGER.debug(
                "Queue mark_sent completed: metric=%s remaining_points=0 values_purged=true",
                metric,
            )

    def schedule_retry(
        self,
        point_id: str,
        *,
        attempts: int,
        next_attempt_at: datetime,
        error_category: str,
        verification_pending: bool,
    ) -> None:
        state = "verification_pending" if verification_pending else "retry_wait"
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE delivery_points
                SET state = ?, attempts = ?, next_attempt_at = ?, last_error = ?
                WHERE point_id = ?
                """,
                (state, attempts, _encode_time(next_attempt_at), error_category, point_id),
            )
        _LOGGER.debug(
            "Queue retry state updated: state=%s attempts=%d category=%s point_present=%s",
            state,
            attempts,
            error_category,
            cursor.rowcount > 0,
        )

    def mark_reauth_pending(self, point_id: str) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE delivery_points
                SET state = 'reauth_pending', last_error = 'oauth_reauthorization_required'
                WHERE point_id = ?
                """,
                (point_id,),
            )
        _LOGGER.debug(
            "Queue reauthentication state updated: state=reauth_pending point_present=%s",
            cursor.rowcount > 0,
        )

    def resume_reauth_pending(self, now: datetime) -> int:
        """Resume preserved values after Home Assistant refreshes the OAuth grant."""
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE delivery_points
                SET state = 'pending', next_attempt_at = ?, last_error = NULL
                WHERE state = 'reauth_pending'
                """,
                (_encode_time(now),),
            )
        _LOGGER.debug("Queue reauthentication states resumed: points=%d", cursor.rowcount)
        return cursor.rowcount

    def mark_terminal(self, point_id: str, error_category: str) -> None:
        """Retain unverified values for explicit operator recovery; never delete silently."""
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE delivery_points
                SET state = 'failed_terminal', last_error = ?
                WHERE point_id = ?
                """,
                (error_category, point_id),
            )
        _LOGGER.debug(
            "Queue terminal state updated: category=%s point_present=%s",
            error_category,
            cursor.rowcount > 0,
        )

    def state_for(self, point_id: str) -> tuple[str, int, str | None]:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT state, attempts, last_error FROM delivery_points WHERE point_id = ?",
                (point_id,),
            ).fetchone()
        if row is None:
            raise KeyError(point_id)
        return str(row[0]), int(row[1]), None if row[2] is None else str(row[2])

    def purge_expired(self, now: datetime) -> None:
        with self._connection() as connection:
            self._purge_expired(connection, _normalise_time(now))
            self._compact_legacy_sent(connection, _normalise_time(now))

    def _create_schema(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS observations (
                    observation_id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL,
                    fingerprint TEXT NOT NULL UNIQUE,
                    measured_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    utc_offset_seconds INTEGER NOT NULL DEFAULT 0,
                    weight_kg TEXT NOT NULL,
                    body_fat_pct TEXT NOT NULL,
                    impedance_ohms TEXT
                );
                CREATE TABLE IF NOT EXISTS dedup_fingerprints (
                    fingerprint TEXT PRIMARY KEY,
                    expires_at TEXT NOT NULL
                );
                """
            )
            columns = {str(row[1]) for row in connection.execute("PRAGMA table_info(observations)")}
            if "utc_offset_seconds" not in columns:
                connection.execute(
                    "ALTER TABLE observations ADD COLUMN utc_offset_seconds "
                    "INTEGER NOT NULL DEFAULT 0"
                )
            self._migrate_delivery_points(connection)
            connection.execute(
                "CREATE INDEX IF NOT EXISTS dedup_fingerprints_expiry "
                "ON dedup_fingerprints(expires_at)"
            )

    def _migrate_delivery_points(self, connection: sqlite3.Connection) -> None:
        row = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'delivery_points'"
        ).fetchone()
        if row is None:
            self._create_delivery_points(connection)
            return
        if "verification_pending" in str(row[0]):
            return
        connection.execute("DROP INDEX IF EXISTS delivery_points_due")
        connection.execute("ALTER TABLE delivery_points RENAME TO delivery_points_v1")
        self._create_delivery_points(connection)
        connection.execute(
            """
            INSERT INTO delivery_points (
                point_id, observation_id, metric, state, attempts, next_attempt_at, last_error
            )
            SELECT point_id, observation_id, metric, state, attempts, next_attempt_at, last_error
            FROM delivery_points_v1
            """
        )
        connection.execute("DROP TABLE delivery_points_v1")

    @staticmethod
    def _create_delivery_points(connection: sqlite3.Connection) -> None:
        states = ", ".join(f"'{state}'" for state in _POINT_STATES)
        connection.executescript(
            f"""
            CREATE TABLE delivery_points (
                point_id TEXT PRIMARY KEY,
                observation_id TEXT NOT NULL,
                metric TEXT NOT NULL CHECK(metric IN ('weight', 'body-fat')),
                state TEXT NOT NULL CHECK(state IN ({states})),
                attempts INTEGER NOT NULL,
                next_attempt_at TEXT NOT NULL,
                last_error TEXT,
                FOREIGN KEY(observation_id)
                    REFERENCES observations(observation_id) ON DELETE CASCADE
            );
            CREATE INDEX delivery_points_due ON delivery_points(state, next_attempt_at);
            """
        )

    @staticmethod
    def _purge_expired(connection: sqlite3.Connection, now: datetime) -> None:
        connection.execute(
            "DELETE FROM dedup_fingerprints WHERE expires_at <= ?",
            (_encode_time(now),),
        )

    @staticmethod
    def _compact_legacy_sent(connection: sqlite3.Connection, now: datetime) -> None:
        rows = connection.execute(
            """
            SELECT o.observation_id, o.fingerprint
            FROM observations AS o
            WHERE EXISTS (
                SELECT 1 FROM delivery_points AS p WHERE p.observation_id = o.observation_id
            )
            AND NOT EXISTS (
                SELECT 1 FROM delivery_points AS p
                WHERE p.observation_id = o.observation_id AND p.state != 'sent'
            )
            """
        ).fetchall()
        for observation_id, fingerprint in rows:
            connection.execute(
                """
                INSERT INTO dedup_fingerprints (fingerprint, expires_at)
                VALUES (?, ?)
                ON CONFLICT(fingerprint) DO UPDATE SET expires_at = excluded.expires_at
                """,
                (str(fingerprint), _encode_time(now + DEDUPLICATION_RETENTION)),
            )
            connection.execute(
                "DELETE FROM observations WHERE observation_id = ?",
                (str(observation_id),),
            )

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._path)
        connection.execute("PRAGMA foreign_keys = ON")
        try:
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()


def _queued_point_from_row(row: tuple[object, ...]) -> QueuedPoint:
    metric = str(row[2])
    value = Decimal(str(row[7] if metric == "weight" else row[8]))
    point = DeliveryPoint(
        point_id=str(row[0]),
        observation_id=str(row[1]),
        metric=metric,
        measured_at=_decode_time(str(row[6])),
        value=value,
        utc_offset_seconds=int(row[9]),
    )
    return QueuedPoint(
        point=point,
        state=str(row[3]),
        attempts=int(row[4]),
        next_attempt_at=_decode_time(str(row[5])),
    )


def _normalise_time(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("queue timestamps must include a timezone")
    return value.astimezone(UTC)


def _encode_time(value: datetime) -> str:
    return _normalise_time(value).isoformat()


def _decode_time(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)

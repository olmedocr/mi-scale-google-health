# Changelog

All notable changes are documented here.

## 0.3.2 - 2026-12-31

- Suppress equivalent retransmissions across 30-second boundaries, including
  after a restart, using a symmetric 90-second whole-second HMAC window that
  also includes normalized body-fat percentage so distinct sources or readings
  remain independent. (#8)

## 0.3.1 - 2026-12-28

- Suppress post-step-off (`mass_removed=True`) echo packets whose RTC timestamp
  ticks forward a few seconds after an already-published live stabilized reading
  with identical mass and impedance, resetting `Stabilized` to `off` immediately
  and preventing a redundant report across 30-second deduplication boundaries.

## 0.3.0 - 2026-12-27

- Add an optional, isolated passive BLE receiver for Xiaomi Mi Body Composition
  Scale 2 (`0x181B`), configurable from the integration options flow and
  disabled by default.
- Recover finalized weight and impedance from post-step-off (`mass_removed=True`)
  advertisements using session tracking and the scale's embedded 7-byte RTC
  timestamp, persisting only the last RTC tuple in private `.storage` to prevent
  stale replays across restarts without storing health values.
- Expose `Mass`, `Impedance`, `Stabilized` (with automatic reset after recovery),
  and diagnostic `Mass non-stabilized` entities when the optional BLE receiver is
  enabled.
- Harden `MeasurementBridge` against Home Assistant startup and integration
  reload restorations (`hass.state != CoreState.running`, initial `None` or
  `unavailable` transitions, and startup-restored body-fat snapshots).

## 0.2.1 - 2026-07-29

- Treat a completed Google Health create operation as authoritative when the
  subsequent readback is forbidden (`HTTP 403`). This prevents a successful
  write from being incorrectly recorded as a terminal delivery failure.
- Keep readback verification mandatory for conflicts and incomplete create
  operations, which lack a completed create confirmation.
- Expand debug diagnostics for source-event correlation, queue transitions,
  operation completion, and verification mismatch categories. Source values,
  entity IDs, and timestamps are included only when this integration is
  explicitly set to `DEBUG`; credentials and HTTP payloads remain redacted.
- Observe both Home Assistant `state_changed` and `state_reported` events so a
  repeated weight or body-fat value can still represent a new weighing.
- Correlate source reports in either order within 30 seconds and expire an
  incomplete pending weight with a dedicated timer when that window closes.

## 0.2.0 - 2026-07-11

- Add local HACS brand asset and translated configuration and credential flows.
- Verify every Google Health point by readback before marking it delivered.
- Preserve OAuth-blocked work for automatic delivery after reauthorization.
- Purge verified measurement values and retain only a 90-second HMAC
  fingerprint for deduplication.
- Remove unused local OAuth, raw-token HTTP transport, obsolete packaging, and
  environment-variable paths.

## 0.1.5 - 2026-07-11

- Preserve the Home Assistant UTC offset at the measurement instant for Google
  Health sample times, including daylight-saving transitions.
- Expire a pending weight after 30 seconds and keep one-person deduplication
  within the same 30-second fingerprint window.
- Create new Google Health data points with `POST` and accept `409` as an
  idempotent result for an already-created deterministic point.
- Add redacted diagnostics for setup, correlation, OAuth, queueing, delivery,
  retries, and reauthentication.

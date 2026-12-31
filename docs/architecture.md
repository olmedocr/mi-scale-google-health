# Architecture

## Flow

```text
Mi Body Composition Scale 2
  -> Xiaomi BLE (or optional passive 0x181B BLE receiver) and Bodymiscale source sensors
  -> mi_scale_google_health
  -> persistent SQLite queue
  -> Google Health POST
  -> Google Health GET verification
```

The integration is designed for one person. Home Assistant keeps source-entity
history and all metrics that its source integrations expose. This component
sends only weight and body-fat percentage to Google Health.

## Optional Passive BLE Receiver (`0x181B`)

By default, the integration only consumes configured Home Assistant sensor
entities and does not touch Bluetooth. When enabled in the integration options,
an isolated passive receiver subscribes to Home Assistant's `bluetooth` bus for
the configured Mi Body Composition Scale 2 MAC address (`0x181B` service data):

- Parses the 13-byte payload in pure Python (`core/ble_scale.py`) with zero
  third-party runtime dependencies.
- Tracks active sessions and the scale's embedded 7-byte RTC timestamp so
  finalized readings that only arrive after stepping off (`mass_removed=True`)
  are recovered once without re-publishing stale or duplicate broadcasts.
- Persists only the last finalized/baseline RTC timestamp tuple in Home
  Assistant private `.storage` (no weight, impedance, or health measurements).
- Exposes `Mass`, `Impedance`, `Stabilized`, and diagnostic `Mass non-stabilized`
  entities so downstream integrations such as BodyMiScale can consume them.

## Measurement and Delivery

1. Startup and reload restorations (`hass.state != CoreState.running`, initial
   `None -> numeric`, or `unavailable -> numeric` transitions) are ignored so
   restored sensor states never queue as new measurements.
2. A live changed or repeated weight report starts a 30-second correlation window.
3. A live changed or repeated body-fat report observed within that window
   completes the measurement. The reports may arrive in either order; an
   incomplete pending weight is discarded when its dedicated 30-second timer
   fires.
4. The component validates values, normalizes weight, preserves the source
   event timestamp and stores the measurement before network I/O.
5. It creates deterministic weight and body-fat points through the Google
   Health collection endpoint.
6. It reads each named point back and compares its ID, metric value, physical
   timestamp, and UTC offset before marking the point delivered. If a completed
   create operation is followed by a forbidden (`403`) readback, that completed
   operation is used as the delivery confirmation.
7. A `409`, pending operation, or temporary `404` during verification remains
   retryable and never uses the completed-operation fallback. OAuth failures
   move work to `reauth_pending`; successful reauthorization resumes it
   automatically.

## Storage and Deduplication

The SQLite queue stores weight and body-fat values only while one or both cloud
points remain unverified. When both are verified, it deletes those values and
stores only an HMAC fingerprint for 90 seconds. For new entries the fingerprint covers the
source, normalized weight, body-fat percentage and UTC capture second.
The queue checks the capture second and the previous and next 89 seconds
against pending and recently verified entries. This also handles out-of-order
arrival. Only the accepted second's fingerprint is stored; a rejected echo
does not extend the window. No capture time or values are added to the
completed fingerprint table.

The database schema is unchanged. Old entries still match by their original
30-second bucket until they are delivered or expire. Rolling back does not
affect delivery IDs or pending values, but the old version cannot recognize
the new fingerprints when checking for retransmissions.

Terminal non-OAuth failures retain their pending values rather than deleting a
measurement silently. Removing integration storage intentionally discards such
unsent work; create a Home Assistant backup first.

## OAuth

Home Assistant Application Credentials owns the OAuth client secret and token.
The integration requests only Google Health health-metrics read and write
scopes. Read access is used solely to verify points created by this integration.

No additional server, inbound listener, webhook, or message broker is used.

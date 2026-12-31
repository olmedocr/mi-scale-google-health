# Mi Scale Google Health

Home Assistant custom integration that sends complete Xiaomi scale measurements
to Google Health without requiring a phone during normal operation.

The integration consumes configured weight and body-fat sensors from the same
scale measurement, persists incomplete cloud work locally, and verifies each
Google Health point by reading it back before marking it delivered. If Google
confirms the create operation but forbids that readback, the completed operation
is used as the delivery confirmation.

## Behavior

```text
Scale BLE broadcast
  -> Home Assistant source sensors
  -> Mi Scale Google Health durable queue
  -> Google Health create and read verification (or completed operation fallback)
```

- No phone, mobile app, Health Connect, manual command, or sync button is used
  after OAuth setup.
- Weight and body-fat points retain the original measurement instant and UTC
  offset, including daylight-saving transitions.
- A complete measurement is deduplicated for 90 seconds using a local HMAC
  fingerprint. The window compares UTC capture times at whole-second precision
  for the same source, normalized weight and body-fat percentage. Captures
  90 seconds apart or more are independent.
- Values remain only while cloud delivery is pending. Once both points are
  confirmed, values are purged and only the short-lived fingerprint remains.
- Google OAuth uses health-metrics read and write scopes so the integration can
  verify the point it created. Existing v0.1.x entries require reauthorization.

This is not medical software. Scale body-composition estimates are not clinical
measurements.

## Installation

Install through HACS as a custom integration repository, then configure it in
Home Assistant. See [installation](docs/installation.md) and
[configuration](docs/configuration.md).

## Compatibility

- Home Assistant `2026.7.1` or later.
- Two fresh source sensors for the same scale and person: weight and body-fat
  percentage.
- A Google OAuth web client entered through Home Assistant Application
  Credentials.

## Security

Never commit or share OAuth credentials, tokens, Home Assistant backups,
configuration exports, logs, entity names, or health data. Read
[SECURITY.md](SECURITY.md), the [threat model](docs/threat-model.md), and the
[runtime debugging guide](docs/runtime-debugging.md) before troubleshooting.

## Development

The core test suite uses synthetic data only:

```sh
python scripts/run_core_tests.py
python -m compileall -q custom_components tests
python scripts/verify_dependencies.py
python scripts/validate_hacs_layout.py
```

The Home Assistant adapter and configuration-flow tests require an isolated
Home Assistant development environment compatible with `hacs.json`.

## License

[MIT](LICENSE)

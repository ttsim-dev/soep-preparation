# Changes

This is a record of all past soep_preparation releases and what went into
them in reverse chronological order.

## x.x.x - 2024-xx-xx

- Update to SOEP-Core v42 (data 1984-2025): `SOEP_VERSION = "V42"`, survey years up to
  2025. `first_nationality` now uses `pgnationiso3n` (SOEP provides `pgnation` only up
  to 2020) and falls back to `pgnation` where the ISO-3N value is missing. New ppathl
  variables `immigration_history` (`mighist`) and `immigration_history_info`
  (`mighist_info`).

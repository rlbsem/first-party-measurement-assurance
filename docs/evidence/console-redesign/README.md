# Measurement Console Visual Redesign Previews

This directory records presentation-only visual modernization previews for the local First-Party Measurement Assurance console (`web/index.html`, `web/style.css`, `web/app.js`).

## Distinction from Historical Acceptance Evidence

- **Immutable historical records:** All original screenshots under `docs/images/*.png` and archived execution records under `docs/evidence/*.json`, `docs/evidence/ga4-warehouse/`, `docs/evidence/google-bigquery/`, `docs/evidence/warehouse-review/`, and `docs/evidence/native-dbt-bigquery/` remain **preserved byte-for-byte**.
- **Presentation previews (this directory):** Captured from the live loopback FastAPI server against the deterministic 29-decision synthetic Evermere fixture using real Chromium (`1440x1080`, `390x900`, `320x900`), comparing the published `origin/main` interface (`before-*.png`) directly against the redesigned Telemetry Signal Diagnostics Workbench (`after-*.png`).

## Captured Views

- `before-health-1440.png` vs `after-health-1440.png` (and `after-health-full-1440.png`): Commercial value separation, conversion discrepancies with live USD variance, admission decision distribution, source lifecycle counts, and recent receipt trail.
- `before-laboratory-1440.png` vs `after-laboratory-1440.png`: Live browser consent gate, consultation request bench, fault-injection probes, GTM-compatible data-layer v1 message, and loopback HTTP activity log.
- `before-proof-1440.png` vs `after-proof-1440.png`: Local DuckDB/dbt reconciliation parity, commercial fact separation proof, execution boundary ledger, and native BigQuery public-sample boundary.
- `after-mobile-health-390.png` and `after-mobile-health-320.png`: Zero-overflow narrow-viewport layouts.

Exact SHA-256 bindings for baseline web files, redesigned web files, and all preview captures are recorded in [provenance.json](provenance.json).

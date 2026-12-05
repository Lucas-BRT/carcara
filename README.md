# carcara

Public subscription-quota telemetry collector and live observatory for [`toly`](https://github.com/Lucas-BRT/toly).

- **Stack:** Rust (`axum` + `sqlx` + `sqlite` WAL) + embedded real-time HTML dashboard.
- **Privacy:** Accepts only anonymized numeric `quota_burn_samples` (no account IDs, session IDs, machine IDs, prompts, or paths).
- **Endpoints:**
  - `GET /` — live HTML visualization
  - `POST /v1/samples` — ingest anonymized quota-drop batches
  - `GET /v1/report.json` — full empirical report
  - `GET /v1/weights.json` — models meeting minimum sample threshold
  - `GET /health` — health check

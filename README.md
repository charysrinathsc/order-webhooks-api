# order-webhooks-api

Local order ingestion and webhook delivery microservice with a companion **Bruno** API collection for contract verification, idempotency triage, pagination consistency, and trace propagation testing.

## Quick Start

```bash
docker compose up -d --build
```

Verify the API is listening:

```bash
curl -s http://127.0.0.1:8080/health
```

## Opening the Collection in Bruno

1. Launch **Bruno**.
2. Click **Open Collection** and select the `bruno-collection/` folder inside this repository.
3. Select the **`v1-staging`** environment in the top-right environment selector to reproduce the active production contract defects, or **`v2-candidate`** to validate fixes against the candidate API.

## Repository Structure

- `docs/api-contract-sla.md` — Active incident brief and API contract requirements.
- `app/main.py` — FastAPI service implementing `/v1` (current production behavior with defects) and `/v2` (candidate endpoints), plus a built-in `/mock-receiver/events` webhook sink.
- `bruno-collection/` — Starter Bruno collection with environments and requests ready for assertion authoring and Collection Runner verification.

## Resetting Database State

```bash
curl -X POST http://127.0.0.1:8080/admin/reset
```

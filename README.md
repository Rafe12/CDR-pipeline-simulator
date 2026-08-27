# CDR Pipeline Simulator

An event-driven billing back-end simulation: ingest call/SMS/data events, rate them against a tariff catalog, and reconcile totals per MVNO — the same shape of system MVNOs use to bill usage they resell from a host network operator.

## Why this is the Python stack, not the Java/Kafka/Mongo/MySQL one

The original spec's primary stack is Spring Boot + Kafka + MongoDB + MySQL/Postgres, run via Docker Compose. That's the right stack for production. It's not runnable in *this* sandbox, though: there's no Docker daemon, no Maven Central access, and no long-lived Kafka/Mongo/MySQL services available here.

So this implementation follows the spec's **documented Python alternative stack** (FastAPI + Decimal-precision rating + SQLite storage in place of Postgres/Mongo), with one substitution: Kafka itself is replaced by `app/kafka_sim.py`, a small in-process broker that preserves the exact semantics the spec cares about — partitions, a keyed producer, **manual offset commits** (no auto-commit), and **poison-pill isolation** (a malformed message is dead-lettered, never crashes the consumer loop).

Every other invariant in the spec is implemented for real, not mocked out:
- **Idempotent rating** keyed on `event_id` — enforced by both an upfront check and a `UNIQUE(event_id)` constraint, so replaying a Kafka offset after a crash never double-charges.
- **Decimal-precision billing** — all money is `decimal.Decimal`, quantized to 6 fractional digits (micros), stored as `TEXT`, never a float, avoiding the rounding bugs float arithmetic introduces at billing scale.
- **Composite tariff lookup** on `(mvno_id, type, country_iso2)`, with **version history** — updating a price creates a new version rather than mutating history, so already-rated CDRs stay auditable against the price that was actually in effect.
- **Coalesced reconciliation sums**, time-window queries, and CSV export.

Swapping `app/kafka_sim.py` for `confluent-kafka`/`kafka-python`, and pointing `app/db.py` at Mongo + Postgres connection strings, is a localized, mechanical change — the rest of the app (`rating.py`, `reconciliation.py`, `tariffs.py`, `main.py`) doesn't know or care which broker/database is underneath.

## Project layout

```
app/
  main.py            FastAPI app — all REST endpoints
  models.py           Pydantic models (CdrEvent, TariffPlanIn/Update)
  db.py                SQLite schema + connection handling
  kafka_sim.py         In-process Kafka-like broker + consumer group
  rating.py            Idempotent, Decimal-precision rating engine
  reconciliation.py    Per-MVNO totals, breakdown, CSV export
  tariffs.py           Tariff CRUD with versioning
  ingestion.py         Publish + consume-and-rate orchestration
  seed_data.py         Seeds the tariff examples from the spec
demo.py                 End-to-end script: generate → rate → reconcile
tests/test_pipeline.py  Pytest suite covering the spec's test checklist
```

## Running it

```bash
pip install -r requirements.txt

# Option A: standalone demo script (no server needed)
python3 demo.py

# Option B: run the API
uvicorn app.main:app --reload --port 8000
python3 -c "from app.seed_data import seed; seed()"   # in another shell

# Option C: run the tests
pytest tests/ -v
```

### Example API session

```bash
# Create a tariff
curl -X POST localhost:8000/api/tariffs -H "Content-Type: application/json" \
  -d '{"mvnoId":"mvno-acme","type":"SMS_MO","countryIso2":"FR","unitPrice":0.01}'

# Publish a CDR
curl -X POST localhost:8000/api/cdr/publish -H "Content-Type: application/json" \
  -d '{"eventId":"evt-1","mvnoId":"mvno-acme","subscriberId":"sub-1","mnoId":"orange-fr",
       "countryIso2":"FR","type":"SMS_MO","quantity":1,"occurredAt":"2026-08-27T10:00:00Z"}'

# Drive the rating consumer (in production this runs continuously in the
# background; it's exposed as an endpoint here since there's no long-lived
# broker process in this demo)
curl -X POST localhost:8000/api/cdr/consume

# Reconcile
curl "localhost:8000/api/reconciliation/mvno-acme?from=2026-08-01T00:00:00Z&to=2026-08-31T23:59:59Z"

# CSV export
curl "localhost:8000/api/reconciliation/mvno-acme/export?from=2026-08-01T00:00:00Z&to=2026-08-31T23:59:59Z"

# Monitoring (Actuator-style)
curl localhost:8000/actuator/health
curl localhost:8000/actuator/metrics
```

## What's simulated vs. real

| Spec requirement | This implementation |
|---|---|
| Kafka consumer group, manual offsets | Real: in-process broker with per-partition committed-offset tracking (`app/kafka_sim.py`) |
| Poison-pill isolation | Real: malformed JSON is caught per-record, dead-lettered, consumer continues |
| Idempotent rating on `event_id` | Real: DB-enforced uniqueness + existence check |
| BigDecimal/micros-precision arithmetic | Real: `decimal.Decimal`, quantized, no floats anywhere in the money path |
| Tariff versioning / audit trail | Real |
| Reconciliation, coalesced sums, CSV export | Real |
| Raw storage schema-flexibility (Mongo) | Simulated via a `raw_json` TEXT column in SQLite |
| Rated storage / composite indexes (Postgres/MySQL) | Simulated via SQLite with equivalent indexes |
| 5000+ CDR/sec, 30M+ daily events | Not load-tested here — SQLite + Python are not the target production substrate; the Java/Kafka/Postgres stack from the spec is what you'd actually load-test |
| Prometheus metrics | Simplified JSON summary at `/actuator/metrics`, not real Prometheus exposition format |

## What "START BUILDING NOW" gave you here

A working, tested reference implementation of the pipeline's core logic and API surface — ingestion, idempotent rating, tariff CRUD, reconciliation, and monitoring endpoints — that runs standalone with no external infrastructure. Porting the rating/reconciliation/tariff logic into the Java/Spring Boot + Kafka + Mongo + Postgres stack for production is a translation exercise at that point, not a design exercise: the schemas, invariants, and API contracts are already proven out here.

This is already saved as `README.md` inside the zip I gave you earlier — let me know if you want a trimmed-down version or one tailored for a different audience (e.g. a shorter one for a repo landing page).

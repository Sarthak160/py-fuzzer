# Templatization Stress Test

This project provides a synthetic API service plus a fuzzer that generates a very large number (e.g. 20,000+) of interlinked API calls to stress-test a templatization/link-extraction engine.

## Components

- FastAPI app (`app/main.py`) exposing multiple entity creation endpoints: users, projects, tasks, comments, files, artifacts, reports.
- Each creation returns rich, nested data with IDs and randomly nested references to prior entities to maximize linkage surface.
- A graph-expansion endpoint to fetch deeply nested combined documents.
- Async fuzzer (`fuzzer/run_fuzzer.py`) that:
  - Spins up (or assumes) the API server
  - Performs waves of creations maintaining an in-memory graph of IDs
  - Randomly injects previously seen IDs into request bodies at several depths
  - Supports configurable total call count, concurrency, and response size amplification.

## Quick Start

1. Install dependencies:

```
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

2. Run API server:

```
uvicorn app.main:app --reload --port 8000
```

3. Run fuzzer (example 20k calls, concurrency 200):

```
python fuzzer/run_fuzzer.py --total 20000 --concurrency 200 --server http://localhost:8000 --max-nest 6 --max-ref-per-doc 15
```

## Design Goals

- High cardinality of distinct IDs across many entity types
- Deep and wide nested JSON structures (controllable) to create extraction load
- Random cross-link injection between unrelated entity types
- Variable response amplification to test large payload handling
- Deterministic seeding option for reproducibility

## Configuration Flags

See `python fuzzer/run_fuzzer.py --help`.

## Output Metrics

Fuzzer periodically prints:

- Calls executed / errors
- Average latency / p95 (approx)
- Distribution of entity types
- Link injection counts

## Extending

Add new entity specs in `app/entities.py` and register an endpoint similar to existing ones; fuzzer auto-discovers via `/schema` endpoint.

## Disclaimer

This is synthetic test code intended for local stress testing; not hardened for production.
# py-fuzzer

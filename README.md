# Webhook Ingestion Engine

A small Python CLI project that processes webhook deliveries and maintains local state.

It demonstrates:
- idempotency using delivery IDs;
- finding version ordering (applied, stale, redundant, rejected);
- tenant-scoped input validation;
- state validation before processing;
- atomic state-file replacement;
- process-level locking to prevent concurrent writers from losing updates;
- deterministic JSON output and readable CLI errors.

> This is a local learning project, not a production webhook service. It has no HTTP endpoint, authentication, authorization, or multi-host storage.

## Requirements

- Python 3.10+
- Linux or macOS (uses POSIX `fcntl` file locking)
- No third-party packages

## Run

```bash
python app.py --input inputs/primary.json --tenant north --state state.json
```

Run the same command again to test replay behavior. To process the next fixture against the same state:

```bash
python app.py --input inputs/secondary.json --tenant north --state state.json
```

Add `--verbose` to print operational logs to stderr.

## Tests

```bash
python -m unittest discover -s tests -v
```

Keep test files named `test_*.py` under `tests/` so unittest discovery finds them.

## Input shape

```json
{
  "tenant": "north",
  "deliveries": [
    {
      "delivery_id": "d1",
      "tenant": "north",
      "finding_id": "f1",
      "version": 1,
      "status": "open"
    }
  ]
}
```

The document tenant must match `--tenant`. A delivery with a different tenant is rejected.

## Processing rules

| Situation | Outcome |
|---|---|
| First event or newer finding version | `applied` |
| Previously recorded delivery ID with identical payload | `duplicate` |
| Older finding version | `stale` |
| Same finding version and same status | `redundant` |
| Delivery ID reused with a different payload | `rejected` |
| Same finding version with a different status | `rejected` |
| Invalid payload or foreign tenant | `rejected` |

Valid in-tenant deliveries are recorded even when stale, redundant, or rejected due to a finding-version conflict. Therefore, replaying those same deliveries is reported as duplicate. A delivery ID conflict is not allowed to overwrite the original ledger entry.

## State-file safety

The engine locks the state file for the complete load/process/save operation. It writes to a temporary file in the same directory, flushes it, and atomically replaces the old state. Atomic replacement protects against partially written files; the lock protects against concurrent processes overwriting one another.

Do not delete `state.json.lock` while the application may be running.

## Before publishing

- Run the full test suite from a clean checkout.
- Keep `state.json`, `state.json.lock`, temporary files, and virtual environments out of Git.
- Do not claim this is a production multi-tenant service.
- For production use, replace JSON-file state with a transactional database and add authentication/authorization and an HTTP receiver.

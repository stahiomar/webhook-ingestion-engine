"""Stateful webhook delivery ingestion exercise."""
from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import pathlib
import sys
import tempfile
from contextlib import contextmanager
from typing import Any

LOG = logging.getLogger("webhook_ingestion")
VALID_STATUSES = ("open", "resolved")


def clean_string(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


def valid_version(value: Any) -> bool:
    # bool is a subclass of int in Python, so reject it explicitly.
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def validate_state(state: Any, tenant: str) -> dict[str, Any]:
    """Validate the complete state before any new event is processed."""
    if not isinstance(state, dict):
        raise ValueError("state must be a JSON object")

    if state.get("tenant") != tenant:
        raise ValueError("state tenant does not match CLI tenant")

    deliveries = state.get("deliveries")
    findings = state.get("findings")

    if not isinstance(deliveries, dict):
        raise ValueError("state deliveries must be an object")
    if not isinstance(findings, dict):
        raise ValueError("state findings must be an object")

    for delivery_id, item in deliveries.items():
        if clean_string(delivery_id) is None:
            raise ValueError("state contains an invalid delivery ID")
        if not isinstance(item, dict):
            raise ValueError(f"invalid saved delivery: {delivery_id}")
        if set(item) != {"tenant", "finding_id", "version", "status"}:
            raise ValueError(f"invalid saved delivery schema: {delivery_id}")
        if item["tenant"] != tenant:
            raise ValueError(f"invalid saved delivery tenant: {delivery_id}")
        if clean_string(item["finding_id"]) is None:
            raise ValueError(f"invalid saved finding ID: {delivery_id}")
        if not valid_version(item["version"]):
            raise ValueError(f"invalid saved version: {delivery_id}")
        if item["status"] not in VALID_STATUSES:
            raise ValueError(f"invalid saved status: {delivery_id}")

    for finding_id, item in findings.items():
        if clean_string(finding_id) is None:
            raise ValueError("state contains an invalid finding ID")
        if not isinstance(item, dict):
            raise ValueError(f"invalid saved finding: {finding_id}")
        if set(item) != {"version", "status"}:
            raise ValueError(f"invalid saved finding schema: {finding_id}")
        if not valid_version(item["version"]):
            raise ValueError(f"invalid saved finding version: {finding_id}")
        if item["status"] not in VALID_STATUSES:
            raise ValueError(f"invalid saved finding status: {finding_id}")

    return state


def load_state(state_path: pathlib.Path, tenant: str) -> dict[str, Any]:
    if not state_path.exists():
        return {"tenant": tenant, "deliveries": {}, "findings": {}}

    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"state contains malformed JSON: {error}") from error
    except UnicodeError as error:
        raise ValueError(f"state is not valid UTF-8: {error}") from error

    return validate_state(state, tenant)


@contextmanager
def state_lock(state_path: pathlib.Path):
    """Prevent concurrent CLI processes from losing each other's updates.

    The lock file is separate from the state file so os.replace() can safely
    replace the state file while the lock remains held.
    """
    lock_path = state_path.with_name(state_path.name + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        with lock_path.open("a", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    except OSError as error:
        raise OSError(f"could not lock state file: {error}") from error


def save_state(state_path: pathlib.Path, state: dict[str, Any]) -> None:
    """Persist state using a same-directory temporary file and atomic replace."""
    temporary_path: pathlib.Path | None = None

    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=state_path.parent,
            prefix=f".{state_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = pathlib.Path(temporary_file.name)
            json.dump(state, temporary_file, indent=2, sort_keys=True)
            temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())

        os.replace(temporary_path, state_path)
        temporary_path = None

        # Make the directory-entry update durable where the OS supports it.
        directory_fd = os.open(state_path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    except OSError as error:
        raise OSError(f"could not save state file: {error}") from error
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                LOG.warning("Could not clean up temporary state file")


def ingest_events(
    payload: dict[str, Any],
    arguments: argparse.Namespace,
) -> dict[str, Any]:
    input_tenant = clean_string(payload.get("tenant"))
    if input_tenant is None:
        raise ValueError("input tenant must be a non-empty string")
    if input_tenant != arguments.tenant:
        raise ValueError("input tenant does not match CLI tenant")

    deliveries = payload.get("deliveries")
    if not isinstance(deliveries, list):
        raise ValueError("deliveries must be a list")

    state_path = pathlib.Path(arguments.state)
    state = load_state(state_path, arguments.tenant)
    results: list[dict[str, Any]] = []

    for row_number, delivery in enumerate(deliveries, start=1):
        if not isinstance(delivery, dict):
            results.append({
                "row": row_number,
                "delivery_id": "",
                "outcome": "rejected",
                "reason": "delivery must be a JSON object",
            })
            continue

        delivery_id = clean_string(delivery.get("delivery_id"))
        if delivery_id is None:
            results.append({
                "row": row_number,
                "delivery_id": "",
                "outcome": "rejected",
                "reason": "invalid delivery_id",
            })
            continue

        delivery_tenant = clean_string(delivery.get("tenant"))
        if delivery_tenant is None:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "invalid tenant",
            })
            continue
        if delivery_tenant != arguments.tenant:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "foreign tenant",
            })
            continue

        finding_id = clean_string(delivery.get("finding_id"))
        if finding_id is None:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "invalid finding_id",
            })
            continue

        version = delivery.get("version")
        if not valid_version(version):
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "version must be a positive integer",
            })
            continue

        status = clean_string(delivery.get("status"))
        if status not in VALID_STATUSES:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "status must be open or resolved",
            })
            continue

        canonical_payload = {
            "tenant": delivery_tenant,
            "finding_id": finding_id,
            "version": version,
            "status": status,
        }

        # Delivery IDs are idempotency keys. A reused ID with changed content
        # is rejected; the original accepted ledger entry is never overwritten.
        if delivery_id in state["deliveries"]:
            if state["deliveries"][delivery_id] == canonical_payload:
                results.append({
                    "row": row_number,
                    "delivery_id": delivery_id,
                    "outcome": "duplicate",
                    "reason": "delivery already processed with same payload",
                })
            else:
                results.append({
                    "row": row_number,
                    "delivery_id": delivery_id,
                    "outcome": "rejected",
                    "reason": "delivery ID conflict",
                })
            continue

        current_finding = state["findings"].get(finding_id)

        if current_finding is None or version > current_finding["version"]:
            state["findings"][finding_id] = {
                "version": version,
                "status": status,
            }
            state["deliveries"][delivery_id] = canonical_payload
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "applied",
                "reason": "newer finding version applied",
            })
            continue

        # Record valid in-tenant deliveries even when stale, redundant, or
        # rejected due to a finding-version conflict. This makes replays
        # deterministic and is required by the fixture's replay expectations.
        state["deliveries"][delivery_id] = canonical_payload

        if version < current_finding["version"]:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "stale",
                "reason": "older finding version ignored",
            })
        elif status == current_finding["status"]:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "redundant",
                "reason": "same finding version and status",
            })
        else:
            results.append({
                "row": row_number,
                "delivery_id": delivery_id,
                "outcome": "rejected",
                "reason": "version conflict",
            })

    outcomes = ("applied", "duplicate", "stale", "redundant", "rejected")
    counts = {
        outcome: sum(1 for result in results if result["outcome"] == outcome)
        for outcome in outcomes
    }

    # Persist before returning a successful result. A failed write must never
    # produce a success JSON response.
    save_state(state_path, state)

    LOG.info(
        "Ingestion completed for tenant=%s counts=%s",
        arguments.tenant,
        counts,
    )
    return {
        "results": results,
        "counts": counts,
        "findings": state["findings"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Replay synthetic webhook deliveries into a local JSON state file."
    )
    parser.add_argument(
        "--input",
        default="inputs/primary.json",
        help="UTF-8 fixture JSON",
    )
    parser.add_argument("--tenant", default="north")
    parser.add_argument(
        "--state",
        default="state.json",
        help="Local state; absent file means empty state",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable informational logs on stderr",
    )
    arguments = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO if arguments.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        input_path = pathlib.Path(arguments.input)
        try:
            payload = json.loads(input_path.read_text(encoding="utf-8"))
        except FileNotFoundError as error:
            raise ValueError(f"input file not found: {input_path}") from error
        except json.JSONDecodeError as error:
            raise ValueError(f"malformed input JSON: {error}") from error
        except UnicodeError as error:
            raise ValueError(f"input is not valid UTF-8: {error}") from error

        if not isinstance(payload, dict):
            raise ValueError("input must be a JSON object")

        state_path = pathlib.Path(arguments.state)
        LOG.info("Starting ingestion for tenant=%s", arguments.tenant)

        # The lock covers load -> process -> save, not just the final write.
        with state_lock(state_path):
            result = ingest_events(payload, arguments)

        print(json.dumps(result, indent=2, sort_keys=True))
        return 0

    except (OSError, ValueError) as error:
        LOG.error("%s", error)
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

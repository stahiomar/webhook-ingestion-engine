from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


def _run_cli(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "app.py", *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


class StarterTests(unittest.TestCase):
    def testCli_whenHelpRequested_returnsUsage(self) -> None:
        result = _run_cli("--help")
        self.assertEqual(result.returncode, 0)
        self.assertIn("--input", result.stdout)

    def testCli_whenInputMissing_reportsReadableError(self) -> None:
        result = _run_cli("--input", "inputs/does-not-exist.json")
        self.assertEqual(result.returncode, 2)
        self.assertIn("error:", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def testCli_whenJsonMalformed_reportsReadableError(self) -> None:
        result = _run_cli("--input", "inputs/malformed-input.txt")
        self.assertEqual(result.returncode, 2)
        self.assertIn("error:", result.stderr)
        self.assertNotIn("Traceback", result.stderr)


class InboxTests(unittest.TestCase):
    def run_fixture(self, fixture: str, state: Path):
        return _run_cli(
            "--input", f"inputs/{fixture}.json",
            "--tenant", "north",
            "--state", str(state),
        )

    def testPrimaryFreshState_returnsExpectedCounts(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            state = Path(temp_dir) / "state.json"
            result = self.run_fixture("primary", state)

            self.assertEqual(result.returncode, 0, result.stderr)
            output = json.loads(result.stdout)

            self.assertEqual(output["counts"], {
                "applied": 3,
                "duplicate": 1,
                "stale": 1,
                "redundant": 0,
                "rejected": 4,
            })

            # d1 is sent again here, but with a different status
            self.assertEqual(output["results"][2]["outcome"], "rejected")
            self.assertEqual(
                output["results"][2]["reason"],
                "delivery ID conflict",
            )

    def testPrimaryReplay_returnsDuplicates(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            state = Path(temp_dir) / "state.json"

            first = self.run_fixture("primary", state)
            second = self.run_fixture("primary", state)

            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(second.returncode, 0, second.stderr)

            output = json.loads(second.stdout)
            self.assertEqual(output["counts"], {
                "applied": 0,
                "duplicate": 6,
                "stale": 0,
                "redundant": 0,
                "rejected": 3,
            })

    def testSecondary_usesSavedState(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            state = Path(temp_dir) / "state.json"

            first = self.run_fixture("primary", state)
            second = self.run_fixture("secondary", state)

            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(second.returncode, 0, second.stderr)

            output = json.loads(second.stdout)
            self.assertEqual(output["counts"], {
                "applied": 2,
                "duplicate": 0,
                "stale": 0,
                "redundant": 1,
                "rejected": 0,
            })

    def testInvalidState_isNotOverwritten(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            state = Path(temp_dir) / "state.json"
            original = b'{"tenant":'
            state.write_bytes(original)

            result = self.run_fixture("primary", state)

            self.assertEqual(result.returncode, 2)
            self.assertIn("error:", result.stderr)
            self.assertEqual(result.stdout, "")
            self.assertEqual(state.read_bytes(), original)

    def testBooleanVersion_isRejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            input_path = Path(temp_dir) / "input.json"
            state = Path(temp_dir) / "state.json"

            payload = {
                "tenant": "north",
                "deliveries": [{
                    "delivery_id": "d1",
                    "tenant": "north",
                    "finding_id": "f1",
                    "version": True,
                    "status": "open",
                }],
            }

            input_path.write_text(json.dumps(payload), encoding="utf-8")

            result = _run_cli(
                "--input", str(input_path),
                "--tenant", "north",
                "--state", str(state),
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            output = json.loads(result.stdout)

            self.assertEqual(output["counts"]["rejected"], 1)
            self.assertEqual(output["findings"], {})
            saved_state = json.loads(state.read_text(encoding="utf-8"))
            self.assertEqual(saved_state["deliveries"], {})
            self.assertEqual(saved_state["findings"], {})


if __name__ == "__main__":
    unittest.main()

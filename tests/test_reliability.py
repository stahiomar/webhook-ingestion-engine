import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app.py"


def run_app(input_path: Path, state_path: Path):
    return subprocess.run(
        [
            sys.executable, str(APP),
            "--input", str(input_path),
            "--tenant", "north",
            "--state", str(state_path),
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )


class ReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)

    def write_input(self, filename: str, delivery_id: str, finding_id: str):
        path = self.directory / filename
        payload = {
            "tenant": "north",
            "deliveries": [{
                "delivery_id": delivery_id,
                "tenant": "north",
                "finding_id": finding_id,
                "version": 1,
                "status": "open",
            }],
        }
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    def testConcurrentProcessesDoNotLoseUpdates(self):
        state = self.directory / "state.json"
        input_a = self.write_input("a.json", "delivery-a", "finding-a")
        input_b = self.write_input("b.json", "delivery-b", "finding-b")

        def command(input_path):
            return [
                sys.executable, str(APP),
                "--input", str(input_path),
                "--tenant", "north",
                "--state", str(state),
            ]

        first = subprocess.Popen(
            command(input_a), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        second = subprocess.Popen(
            command(input_b), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        _, first_error = first.communicate(timeout=20)
        _, second_error = second.communicate(timeout=20)

        self.assertEqual(first.returncode, 0, first_error)
        self.assertEqual(second.returncode, 0, second_error)

        saved = json.loads(state.read_text(encoding="utf-8"))
        self.assertEqual(set(saved["findings"]), {"finding-a", "finding-b"})
        self.assertEqual(set(saved["deliveries"]), {"delivery-a", "delivery-b"})

    def testFailedStateWriteDoesNotReturnSuccess(self):
        state = self.directory / "state.json"
        state.mkdir()  # os.replace(file, existing directory) must fail
        input_path = self.write_input("input.json", "delivery-a", "finding-a")

        result = run_app(input_path, state)

        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("error:", result.stderr)

    def testInvalidStateStructureIsNotOverwritten(self):
        state = self.directory / "state.json"
        original = b'{"tenant":"north","deliveries":[],"findings":{}}'
        state.write_bytes(original)
        input_path = self.write_input("input.json", "delivery-a", "finding-a")

        result = run_app(input_path, state)

        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertEqual(state.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()

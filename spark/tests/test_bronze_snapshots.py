import hashlib
import io
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock

from spark.bronze_snapshots import stage_snapshots


class TestBronzeStaging(unittest.TestCase):
    def test_stage_verifies_checksum_and_preserves_lineage(self):
        key = "bronze/bootstrap-static/season=2026-27/date=2026-12-13/17-00-00.json"
        raw = b'{"elements": [{"id": 1}]}'
        metadata = {
            "source": "fpl",
            "endpoint": "bootstrap-static",
            "season": "2026-27",
            "slot": "2026-12-13T17:00:00Z",
            "extracted-at": "2026-12-13T17:00:04.382648967Z",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "status": "success",
            "run-id": "scheduled__2026-12-13T17:00:00+00:00",
        }
        client = Mock()
        client.get_paginator.return_value.paginate.return_value = [{"Contents": [{"Key": key}]}]
        client.get_object.side_effect = lambda **_: {"Body": io.BytesIO(raw), "Metadata": metadata}
        day = date(2026, 12, 13)
        with tempfile.TemporaryDirectory() as directory:
            staged = Path(directory) / "snapshots.jsonl"
            source_objects = stage_snapshots(client, "fpl-test", "bootstrap-static", "2026-27", day, staged)
            record = json.loads(staged.read_text())
            self.assertEqual(source_objects, 1)
            self.assertEqual(record["bronze_key"], key)
            self.assertEqual(record["payload"], raw.decode())
            self.assertEqual(record["slot"], "2026-12-13T17:00:00+00:00")
            self.assertEqual(record["extracted_at"], "2026-12-13T17:00:04.382648+00:00")
            self.assertEqual(record["source_run_id"], metadata["run-id"])
            metadata["slot"] = "2026-12-13T18:00:00Z"
            with self.assertRaisesRegex(ValueError, "metadata does not match"):
                stage_snapshots(client, "fpl-test", "bootstrap-static", "2026-27", day, staged)
            metadata["sha256"] = "bad checksum"
            with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
                stage_snapshots(client, "fpl-test", "bootstrap-static", "2026-27", day, staged)

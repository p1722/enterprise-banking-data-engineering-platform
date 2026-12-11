from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from src.ingestion.api_source import ingest_api


class FakeResponse:
    def __init__(self, value):
        self.body = json.dumps(value).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self):
        return self.body


class ApiIngestionTests(unittest.TestCase):
    def test_api_pages_are_saved_and_repeat_fetch_is_idempotent(self):
        records = [{"id": index, "name": f"synthetic-{index}"} for index in range(3)]
        requests = []

        def fake_urlopen(request, timeout):
            params = parse_qs(urlsplit(request.full_url).query)
            offset = int(params["offset"][0])
            limit = int(params["limit"][0])
            requests.append((offset, timeout))
            return FakeResponse({"data": records[offset:offset + limit]})

        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir) / "bronze"
            with patch("src.ingestion.api_source.urlopen", side_effect=fake_urlopen):
                first = ingest_api("https://example.invalid/transactions?api_key=do-not-log", "transactions", root, page_size=2, retries=0)
                second = ingest_api("https://example.invalid/transactions?api_key=do-not-log", "transactions", root, page_size=2, retries=0)
            self.assertEqual(first["status"], "SUCCESS")
            self.assertEqual(first["rows_written"], 3)
            self.assertEqual(second["status"], "SKIPPED")
            self.assertEqual(requests[0][0], 0)
            self.assertEqual(requests[1][0], 2)
            audit = (root / "_audit" / "ingestion_audit.jsonl").read_text(encoding="utf-8")
            self.assertNotIn("do-not-log", audit)


if __name__ == "__main__":
    unittest.main()

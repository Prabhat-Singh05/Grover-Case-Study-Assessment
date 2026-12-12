import json
import unittest
from datetime import UTC, datetime

from generate import build_file


class GeneratorTest(unittest.TestCase):
    def test_files_are_ndjson_between_2_and_16_kb(self):
        for _ in range(200):
            body, rows = build_file(datetime.now(UTC))
            self.assertTrue(2 * 1024 <= len(body) <= 16 * 1024)
            events = [json.loads(line) for line in body.decode().splitlines()]
            self.assertEqual(len(events), rows)


if __name__ == "__main__":
    unittest.main()

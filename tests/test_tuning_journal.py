import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from app import tuning_journal


class TuningJournalTests(unittest.TestCase):
    def test_append_and_read_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sub" / "journal.jsonl"
            self.assertTrue(
                tuning_journal.append_event(
                    "signal", {"symbol": "BTCUSDc", "entry": Decimal("1.5")}, path
                )
            )
            self.assertTrue(
                tuning_journal.append_event("blocked", {"symbol": "BTCUSDc", "gate": "daily_loss"}, path)
            )
            events = tuning_journal.read_events(path)

        self.assertEqual([e["event"] for e in events], ["signal", "blocked"])
        self.assertEqual(events[0]["entry"], "1.5")
        self.assertIn("logged_at", events[0])

    def test_read_skips_corrupt_lines_and_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "journal.jsonl"
            self.assertEqual(tuning_journal.read_events(path), [])
            path.write_text('{"event": "signal"}\nNOT JSON\n\n{"event": "filled"}\n', encoding="utf-8")
            events = tuning_journal.read_events(path)

        self.assertEqual([e["event"] for e in events], ["signal", "filled"])

    def test_append_never_raises(self) -> None:
        # Đường dẫn không hợp lệ (thư mục cha là 1 file) -> trả False, không ném lỗi.
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("x", encoding="utf-8")
            self.assertFalse(
                tuning_journal.append_event("signal", {"a": 1}, blocker / "journal.jsonl")
            )


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import time
import unittest

from app.vector_core import cleanup_stale_mmap_dirs


class CleanupStaleMmapDirsTests(unittest.TestCase):
    def test_removes_only_stale_mmap_directories(self) -> None:
        now = time.time()
        old_ts = now - 25 * 3600
        fresh_ts = now - 2 * 3600
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stale_mmap = root / "b11_mmap_old"
            fresh_mmap = root / "b11_MMAP_new"
            stale_other = root / "other_old_dir"
            stale_file = root / "mmap_notes.txt"
            stale_mmap.mkdir()
            (stale_mmap / "a.bin").write_bytes(b"123")
            fresh_mmap.mkdir()
            stale_other.mkdir()
            stale_file.write_text("keep", encoding="utf-8")

            os.utime(stale_mmap, (old_ts, old_ts))
            os.utime(fresh_mmap, (fresh_ts, fresh_ts))
            os.utime(stale_other, (old_ts, old_ts))
            os.utime(stale_file, (old_ts, old_ts))

            removed = cleanup_stale_mmap_dirs([root, root / "missing"], max_age_hours=24.0, now_ts=now)

            self.assertEqual(removed, [str(stale_mmap)])
            self.assertFalse(stale_mmap.exists())
            self.assertTrue(fresh_mmap.exists())
            self.assertTrue(stale_other.exists())
            self.assertTrue(stale_file.exists())


if __name__ == "__main__":
    unittest.main()

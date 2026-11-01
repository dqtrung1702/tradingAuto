from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from app import notifier
from app.config import Settings


class PeriodicNotifierTests(unittest.TestCase):
    def test_snapshot_failure_is_logged_and_next_notification_cycle_runs(self) -> None:
        settings = Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_chat_id="test-chat",
            notify_seconds=5,
        )
        with (
            patch.object(
                notifier,
                "snapshot_from_store",
                side_effect=[RuntimeError("temporary analyzer failure"), None],
            ) as snapshot,
            patch.object(
                notifier.asyncio,
                "sleep",
                new_callable=AsyncMock,
                side_effect=[None, asyncio.CancelledError],
            ),
            patch.object(notifier.logger, "exception") as log_failure,
        ):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(notifier.periodic_notify(settings))

        self.assertEqual(snapshot.call_count, 2)
        log_failure.assert_called_once()


if __name__ == "__main__":
    unittest.main()

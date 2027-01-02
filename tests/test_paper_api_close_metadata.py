from __future__ import annotations

from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from app import paper_api


class _MalformedBodyRequest:
    def __init__(self, body: bytes, experimental_flows: object | None = None) -> None:
        self._body = body
        self.app = SimpleNamespace(
            state=SimpleNamespace(experimental_flows=experimental_flows)
        )

    async def body(self) -> bytes:
        return self._body


class MalformedCloseMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def test_paper_close_warns_and_still_closes_without_metadata(self) -> None:
        service = MagicMock()
        trade = object()
        service.close_position.return_value = trade
        request = _MalformedBodyRequest(b"{")

        with (
            patch.object(paper_api, "_service", return_value=service),
            patch.object(paper_api, "_trade_data", return_value={"closed": True}),
            self.assertLogs(paper_api.logger, level="WARNING") as logs,
        ):
            result = await paper_api.close_position("paper-1", request)

        self.assertEqual(result, {"closed": True})
        service.close_position.assert_called_once_with("paper-1")
        self.assertIn("close metadata", logs.output[0].lower())

    async def test_experimental_close_warns_and_still_closes_without_metadata(self) -> None:
        manager = MagicMock()
        trade = object()
        manager.close_position.return_value = trade
        request = _MalformedBodyRequest(b"{", manager)

        with (
            patch.object(paper_api, "_trade_data", return_value={"closed": True}),
            self.assertLogs(paper_api.logger, level="WARNING") as logs,
        ):
            result = await paper_api.close_experimental_flow_position(
                "X1",
                "flow-1",
                request,
            )

        self.assertEqual(result, {"closed": True})
        manager.close_position.assert_called_once_with("X1", "flow-1")
        self.assertIn("close metadata", logs.output[0].lower())

    async def test_paper_close_warns_on_invalid_utf8_and_non_dict_body(self) -> None:
        for payload in (b"\xff\xfe", b"[1, 2, 3]", b"123"):
            service = MagicMock()
            service.close_position.return_value = object()
            request = _MalformedBodyRequest(payload)
            with (
                patch.object(paper_api, "_service", return_value=service),
                patch.object(paper_api, "_trade_data", return_value={"closed": True}),
                self.assertLogs(paper_api.logger, level="WARNING") as logs,
            ):
                result = await paper_api.close_position("paper-2", request)

            self.assertEqual(result, {"closed": True})
            service.close_position.assert_called_once_with("paper-2")
            self.assertIn("close metadata", logs.output[0].lower())


if __name__ == "__main__":
    unittest.main()

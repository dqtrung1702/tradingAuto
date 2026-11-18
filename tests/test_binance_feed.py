from __future__ import annotations

import json
import unittest
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pandas as pd

from app.binance_feed import BinanceFeed
from app.config import Settings
from app.symbol_specs import (
    CENT_SYMBOL_SPECS,
    get_external_symbol,
    resolve_canonical_symbol,
)


class BinanceFeedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = Settings(data_provider="binance", symbol="BTCUSDc")
        # Khởi tạo feed nhưng không kích hoạt kết nối WebSocket thật
        self.feed = BinanceFeed(self.settings)

    def tearDown(self) -> None:
        self.feed.close()

    def test_canonical_resolution(self) -> None:
        self.assertEqual(resolve_canonical_symbol("BTCUSDc"), "BTCUSDc")
        self.assertEqual(resolve_canonical_symbol("btcusdt"), "BTCUSDc")
        self.assertEqual(resolve_canonical_symbol("btc"), "BTCUSDc")

        self.assertEqual(resolve_canonical_symbol("ETHUSDc"), "ETHUSDc")
        self.assertEqual(resolve_canonical_symbol("ethusdt"), "ETHUSDc")

        self.assertEqual(resolve_canonical_symbol("XAUUSDc"), "XAUUSDc")
        self.assertEqual(resolve_canonical_symbol("PAXGUSDT"), "XAUUSDc")
        self.assertEqual(resolve_canonical_symbol("paxg"), "XAUUSDc")
        self.assertEqual(resolve_canonical_symbol("gold"), "XAUUSDc")

    def test_external_symbol_mapping(self) -> None:
        self.assertEqual(get_external_symbol("BTCUSDc"), "BTCUSDT")
        self.assertEqual(get_external_symbol("ETHUSDc"), "ETHUSDT")
        self.assertEqual(get_external_symbol("XAUUSDc"), "PAXGUSDT")

    def test_cent_symbol_specs(self) -> None:
        btc_spec = CENT_SYMBOL_SPECS["BTCUSDc"]
        eth_spec = CENT_SYMBOL_SPECS["ETHUSDc"]
        xau_spec = CENT_SYMBOL_SPECS["XAUUSDc"]

        # Chuẩn Phương án A:
        self.assertEqual(btc_spec["trade_contract_size"], Decimal("0.01"))
        self.assertEqual(eth_spec["trade_contract_size"], Decimal("0.01"))
        self.assertEqual(xau_spec["trade_contract_size"], Decimal("1.0"))

        self.assertEqual(btc_spec["currency_profit"], "USD")
        self.assertEqual(xau_spec["currency_profit"], "USD")

    def test_list_symbols(self) -> None:
        symbols = self.feed.list_symbols()
        names = {s["name"] for s in symbols}
        self.assertEqual(names, {"BTCUSDc", "ETHUSDc", "XAUUSDc"})

    def test_handle_ws_bookticker(self) -> None:
        raw_msg = json.dumps({
            "stream": "btcusdt@bookTicker",
            "data": {
                "s": "BTCUSDT",
                "b": "65100.50",
                "a": "65100.60",
                "B": "1.50",
                "A": "2.00",
            }
        })
        self.feed._handle_ws_message(raw_msg)
        tick = self.feed.latest_tick("BTCUSDc")
        self.assertIsNotNone(tick)
        self.assertEqual(tick["bid"], 65100.50)
        self.assertEqual(tick["ask"], 65100.60)
        self.assertEqual(tick["last"], 65100.55)
        self.assertEqual(tick["symbol"], "BTCUSDc")

    def test_resample_custom_timeframe(self) -> None:
        # Mock dữ liệu 18 nến 1m để resample thành 2 nến 9m
        dates = pd.date_range("2026-01-01 00:00:00", periods=18, freq="1min", tz="UTC")
        mock_df = pd.DataFrame({
            "datetime": dates,
            "open": [100.0] * 18,
            "high": [105.0] * 18,
            "low": [98.0] * 18,
            "close": [102.0] * 18,
            "volume": [10.0] * 18,
            "volume_real": [10.0] * 18,
            "tick_count": [5] * 18,
        })

        with patch.object(self.feed, "_fetch_raw_klines", return_value=mock_df):
            df_9m = self.feed.fetch_rates("BTCUSDc", "9min", count=2)
            self.assertEqual(len(df_9m), 2)
            self.assertEqual(df_9m.iloc[0]["open"], 100.0)
            self.assertEqual(df_9m.iloc[0]["volume"], 90.0)  # 9 x 10


if __name__ == "__main__":
    unittest.main()

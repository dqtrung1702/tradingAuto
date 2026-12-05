"""Các Cá Thể Luồng Giao Dịch Độc Lập Ngang Hàng — Chỉ Gom Nhóm Theo Mã Giao Dịch:
  1) Nhóm XAUUSDc (`L4, L5, L7, L8, L9, L10`, hoạt động ngang hàng cùng `XAU L1, L2` = 8 luồng độc lập của XAUUSDc) — cấu hình tại `configs/experimental_flows_config.json`, DB `data/l4..l10_paper_trading.sqlite3`, nhãn `auto_l4..auto_l10`:
     - XAU L4 : OB Breaker        (9min / 45min / 3h, RR=1.6, Phiên Âu–Mỹ)
     - XAU L5 : FVG IFVG Aligned  (9min / 45min / 3h, RR=1.6, Phiên Âu–Mỹ)
     - XAU L7 : FVG Displacement  (9min / 45min / 3h, RR=1.6, Phiên Âu–Mỹ)
     - XAU L8 : Liquidity SFP     (3min / 9min / 45min, SL [12..25], TP [20..40], RR=1.8, Lọc mốc cứng >= 3.0đ, bỏ HTF Swing)
     - XAU L9 : EMA21 Pullback    (15min / 1h / 4h, RR=1.5, Sóng Trend hồi nông phiên Âu–Mỹ)
     - XAU L10: Range Breakout    (15min / 1h / 4h, RR=1.5, Phá biên 20 nến phiên Âu–Mỹ)
     *(Lưu ý: L3 và L6 của XAU đã được loại bỏ sau kiểm định thực nghiệm).*

  2) Nhóm BTCUSDc (`B3, B4, B5`, hoạt động ngang hàng cùng `BTC B1, B2` = 5 luồng độc lập của BTCUSDc) — cấu hình riêng tại `configs/btc_flows_config.json`, DB `data/btc_b3..btc_b5_paper_trading.sqlite3`, nhãn `auto_b3..auto_b5`:
     - BTC B3 : EMA21 Pullback    (15min / 1h / 4h, SL [420..1150], TP [700..1900], RR=1.6, 24/7)
     - BTC B4 : OB Breaker        (9min / 20min / 4h, SL [420..1050], TP [700..1800], RR=1.6, 24/7)
     - BTC B5 : FVG Displacement  (5min / 1h / 4h, SL [420..1000], TP [680..1700], RR=1.6, Đồng pha 1h==4h, 24/7)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import sys
from typing import Any

import pandas as pd

from .config import Settings
from .configs import (
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    EFFECTIVE_BUFFER_CAP_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    PRIMARY_RR,
    THICK_ZONE_CE_THRESHOLD_ATR,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    get_risk_profile,
)
from .indicators import atr
from . import liquidity_context
from .market_data import MT5MarketDataService
from .smc_data_quality import VALID_STRATEGY_TIMEFRAMES

TIMEFRAMES: dict[str, pd.Timedelta] = {
    tf: (
        pd.Timedelta(days=7) if tf == "1w" else
        pd.Timedelta(days=30) if tf == "1M" else
        pd.Timedelta(tf)
    )
    for tf in VALID_STRATEGY_TIMEFRAMES
}
from .paper_api import PaperTradingService
from .paper_store import PaperStore
from .paper_trading import Quote, entry_price
from .smc_strategy import (
    Bias,
    SMCZone,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_standalone_sfp_sweep,
    has_mss_displacement,
)

logger = logging.getLogger(__name__)

ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
EXPERIMENTAL_CONFIG_PATH = ROOT_DIR / "configs" / "experimental_flows_config.json"
BTC_FLOWS_CONFIG_PATH = ROOT_DIR / "configs" / "btc_flows_config.json"


def load_all_flow_overrides() -> dict[str, dict[str, Any]]:
    """Đọc cấu hình tách biệt của cả nhóm XAU (`experimental_flows_config.json`) và BTC (`btc_flows_config.json`)."""
    merged: dict[str, dict[str, Any]] = {}
    for path in (EXPERIMENTAL_CONFIG_PATH, BTC_FLOWS_CONFIG_PATH):
        try:
            if path.exists():
                raw = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if isinstance(v, dict):
                            merged[str(k).upper()] = v
        except Exception:
            pass
    return merged


@dataclass
class ExperimentalFlowConfig:
    flow_id: str
    name: str
    poi_kind: str
    symbol: str = "XAUUSDc"
    enabled: bool = True
    trigger_tf: str = "9min"
    setup_tf: str = "45min"
    macro_tf: str = "3h"
    displacement_mult: float = 0.50
    buffer_atr_mult: float = 0.80
    swing_left: int = 2
    primary_rr: float = PRIMARY_RR
    max_chase_atr: float = L1_MAX_CHASE_ATR
    max_mss_body_atr: float = L1_MAX_MSS_BODY_ATR
    zone_ttl_bars: int = 48
    retest_window_bars: int = 12
    min_penetration_atr: float = 0.04
    max_penetration_atr: float = 0.85
    min_wick_body_ratio: float = 1.25
    eqh_tolerance_atr: float = 0.12
    allow_counter_setup: bool = True
    min_pool_score: float = 0.0
    exclude_htf_swing: bool = False
    breakout_lookback: int = 20
    london_ny_only: bool = False
    align_setup_bias: bool = False
    buffer_cap_atr: float | None = None
    sl_min_dist: float | None = None
    sl_max_dist: float | None = None
    max_sl_atr: float | None = None
    max_sl_chase_atr: float | None = None
    tp_floor: float | None = None
    tp_ceiling: float | None = None
    db_path: str = "data/l4_paper_trading.sqlite3"
    initial_balance: float = 4000.0
    live_mode: bool = False


DEFAULT_XAU_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="L4",
        name="XAU L4: OB Breaker (9m/45m/3h)",
        poi_kind="breaker_ob",
        symbol="XAUUSDc",
        trigger_tf="9min",
        setup_tf="45min",
        macro_tf="3h",
        displacement_mult=0.50,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.6,
        london_ny_only=True,
        db_path="data/l4_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="L5",
        name="XAU L5: FVG IFVG Aligned (9m/45m/3h)",
        poi_kind="ifvg",
        symbol="XAUUSDc",
        trigger_tf="9min",
        setup_tf="45min",
        macro_tf="3h",
        displacement_mult=0.55,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.6,
        london_ny_only=True,
        align_setup_bias=True,
        db_path="data/l5_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="L7",
        name="XAU L7: FVG Displacement Aligned (9m/45m/3h)",
        poi_kind="displacement_fvg",
        symbol="XAUUSDc",
        trigger_tf="9min",
        setup_tf="45min",
        macro_tf="3h",
        displacement_mult=0.55,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.6,
        london_ny_only=True,
        align_setup_bias=True,
        db_path="data/l7_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="L8",
        name="XAU L8: Liquidity SFP Scalp (3m/9m/45m)",
        poi_kind="sfp_sweep",
        symbol="XAUUSDc",
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="45min",
        buffer_atr_mult=1.15,
        swing_left=3,
        primary_rr=1.8,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=3.0,
        exclude_htf_swing=True,
        buffer_cap_atr=1.35,
        sl_min_dist=12.0,
        sl_max_dist=25.0,
        max_sl_atr=4.5,
        max_sl_chase_atr=5.5,
        tp_floor=20.0,
        tp_ceiling=40.0,
        db_path="data/l8_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="L9",
        name="XAU L9: Trend EMA21 Pullback (15m/1h/4h)",
        poi_kind="ema_pullback",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.45,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.5,
        max_mss_body_atr=1.80,
        london_ny_only=True,
        db_path="data/l9_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="L10",
        name="XAU L10: Range Breakout-20 Aligned (15m/1h/4h)",
        poi_kind="range_breakout",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.5,
        max_chase_atr=1.00,
        breakout_lookback=20,
        london_ny_only=True,
        align_setup_bias=True,
        db_path="data/l10_paper_trading.sqlite3",
        live_mode=True,
    ),
)

DEFAULT_BTC_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="B3",
        name="BTC B3: Trend EMA21 Pullback (15m/1h/4h)",
        poi_kind="ema_pullback",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.70,
        swing_left=3,
        primary_rr=1.6,
        max_mss_body_atr=1.80,
        london_ny_only=False,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
        db_path="data/btc_b3_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="B4",
        name="BTC B4: OB Breaker (9m/20m/4h)",
        poi_kind="breaker_ob",
        symbol="BTCUSDc",
        trigger_tf="9min",
        setup_tf="20min",
        macro_tf="4h",
        displacement_mult=0.60,
        buffer_atr_mult=0.80,
        swing_left=3,
        primary_rr=1.6,
        london_ny_only=False,
        align_setup_bias=False,
        buffer_cap_atr=1.00,
        sl_min_dist=420.0,
        sl_max_dist=1050.0,
        max_sl_atr=3.4,
        max_sl_chase_atr=4.8,
        tp_floor=700.0,
        tp_ceiling=1800.0,
        db_path="data/btc_b4_paper_trading.sqlite3",
        live_mode=True,
    ),
    ExperimentalFlowConfig(
        flow_id="B5",
        name="BTC B5: FVG Displacement Aligned (5m/1h/4h)",
        poi_kind="displacement_fvg",
        symbol="BTCUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.60,
        buffer_atr_mult=0.95,
        swing_left=3,
        primary_rr=1.6,
        london_ny_only=False,
        align_setup_bias=True,
        buffer_cap_atr=1.15,
        sl_min_dist=420.0,
        sl_max_dist=1000.0,
        max_sl_atr=4.2,
        max_sl_chase_atr=5.5,
        tp_floor=680.0,
        tp_ceiling=1700.0,
        db_path="data/btc_b5_paper_trading.sqlite3",
        live_mode=True,
    ),
)

XAU_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_XAU_FLOWS)
BTC_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_BTC_FLOWS)
DEFAULT_EXPERIMENTAL_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    *DEFAULT_XAU_FLOWS,
    *DEFAULT_BTC_FLOWS,
)


class ExperimentalFlowRunner:
    """Bộ chạy chiến lược Paper Trade độc lập cho 1 luồng thử nghiệm (L3..L10)."""

    def __init__(
        self,
        config: ExperimentalFlowConfig,
        market_data: MT5MarketDataService,
        settings: Settings,
        live_executor: Any | None = None,
    ) -> None:
        self.config = config
        self.market_data = market_data
        self.settings = settings
        self.live_executor = live_executor
        db_file = Path(config.db_path)
        if not db_file.is_absolute():
            db_file = ROOT_DIR / db_file
        lev = int(getattr(settings, "paper_leverage", 500) or 500)
        self.store = PaperStore(db_file)
        self.store.initialize(
            initial_balance=Decimal(str(config.initial_balance)),
            leverage=lev,
        )
        self.service = PaperTradingService(
            self.store,
            market_data,
            isolated_paper_label=config.flow_id,
        )
        self._last_trigger_at: pd.Timestamp | None = None
        self._bias: Bias | None = None
        self._setup_bias: Bias | None = None
        self._trigger_bias: Bias | None = None
        self._latest_status: str = "Đang chờ nến đóng..."
        self._last_error: str | None = None

    async def recover(self) -> None:
        if not self.config.enabled or (self.config.live_mode and self.live_executor is not None):
            self.service.recovery_complete = True
            return
        try:
            await self.service.recover()
        except Exception as exc:
            logger.warning("[%s] Không thể recover Paper service: %s", self.config.flow_id, exc)
            self.service.recovery_complete = not bool(self.store.get_open_positions())

    def required_timeframes(self) -> set[str]:
        if not self.config.enabled:
            return set()
        return {self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf}

    def process_tick(self, quote: Quote) -> None:
        """Xử lý khớp SL/TP, dời Break-Even (1.2R) và Momentum Ratchet trên từng tick thời gian thực."""
        if not self.config.enabled or (self.config.live_mode and self.live_executor is not None):
            return
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        try:
            self.service.process_tick(quote)
        except Exception as exc:
            logger.debug("[%s] process_tick paper_service error: %s", self.config.flow_id, exc)

    def warm_up(self, symbol: str, closed_frames: dict[str, pd.DataFrame]) -> None:
        """Khởi tạo trạng thái Bias & vùng POI ngay khi khởi động server (không bắn lệnh trễ trên nến cũ)."""
        if symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        if not self.config.enabled:
            self._latest_status = "⏸️ Đang tắt"
            return
        trig_df = closed_frames.get(self.config.trigger_tf, pd.DataFrame())
        setup_df = closed_frames.get(self.config.setup_tf, pd.DataFrame())
        macro_df = closed_frames.get(self.config.macro_tf, pd.DataFrame())
        if trig_df.empty or setup_df.empty or macro_df.empty or len(trig_df) < 20:
            self._latest_status = f"⏳ Chờ đủ dữ liệu ({self.config.trigger_tf}/{self.config.setup_tf}/{self.config.macro_tf})"
            return
        latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
        self._last_trigger_at = latest_ts
        self._evaluate_closed_bar(None, trig_df, setup_df, macro_df, latest_ts, allow_open=False)

    def on_quote(self, quote: Quote, closed_frames: dict[str, pd.DataFrame]) -> None:
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        self.process_tick(quote)

        if not self.config.enabled:
            self._latest_status = "⏸️ Đang tắt"
            return

        trig_df = closed_frames.get(self.config.trigger_tf, pd.DataFrame())
        setup_df = closed_frames.get(self.config.setup_tf, pd.DataFrame())
        macro_df = closed_frames.get(self.config.macro_tf, pd.DataFrame())
        if trig_df.empty or setup_df.empty or macro_df.empty or len(trig_df) < 20:
            self._latest_status = f"⏳ Chờ đủ dữ liệu ({self.config.trigger_tf}/{self.config.setup_tf}/{self.config.macro_tf})"
            return

        latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
        prev_ts = self._last_trigger_at
        if prev_ts is not None and latest_ts <= prev_ts:
            return
        self._last_trigger_at = latest_ts

        # Chống khớp lệnh muộn trên nến lịch sử cũ khi vừa khởi động hoặc vừa bấm Lưu cấu hình giữa cây nến
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        is_fresh_bar_close = (prev_ts is not None and latest_ts > prev_ts) or (
            abs((quote_utc - bar_close_utc).total_seconds()) <= 45.0
        )
        self._evaluate_closed_bar(
            quote, trig_df, setup_df, macro_df, latest_ts, allow_open=is_fresh_bar_close
        )
        if (
            self._last_error
            and ("đã cũ" in self._last_error or "fresh quote" in self._last_error.casefold())
            and abs((quote_utc - bar_close_utc).total_seconds()) <= 45.0
        ):
            self._last_trigger_at = prev_ts

    def _compute_sl_tp(
        self,
        side: Bias,
        entry: Decimal,
        zone: SMCZone,
        trig_df: pd.DataFrame,
    ) -> tuple[Decimal, Decimal] | None:
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return None
        atr_dec = Decimal(str(round(cur_atr, 6)))
        buffer = atr_dec * Decimal(str(self.config.buffer_atr_mult))
        eff_buf_cap = (
            self.config.buffer_cap_atr
            if self.config.buffer_cap_atr is not None
            else EFFECTIVE_BUFFER_CAP_ATR
        )
        local_buffer = min(buffer, atr_dec * Decimal(str(eff_buf_cap)))
        retest_win = min(len(trig_df), max(6, self.config.swing_left * 3))
        recent = trig_df.tail(retest_win)
        is_sfp = str(getattr(zone, "kind", "")).lower() == "sfp_sweep"
        zone_w = float(zone.upper) - float(zone.lower)
        if not is_sfp and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
            zone_anchor = Decimal(str(round(0.5 * (float(zone.lower) + float(zone.upper)), 6)))
        else:
            zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))
        zone_prot = zone_anchor - local_buffer if side == "buy" else zone_anchor + local_buffer

        if side == "buy":
            struct_ext = Decimal(str(float(recent["low"].min())))
            stop = struct_ext - local_buffer if is_sfp else min(struct_ext - local_buffer, zone_prot)
            raw_dist_f = float(entry - stop)
        else:
            struct_ext = Decimal(str(float(recent["high"].max())))
            stop = struct_ext + local_buffer if is_sfp else max(struct_ext + local_buffer, zone_prot)
            raw_dist_f = float(stop - entry)

        chase_sl_cap = (
            float(self.config.max_sl_chase_atr)
            if self.config.max_sl_chase_atr is not None
            else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
        )
        if raw_dist_f > chase_sl_cap * cur_atr:
            self._latest_status = f"🛡️ Bỏ qua do SL cấu trúc quá rộng ({raw_dist_f / cur_atr:.2f}x ATR > {chase_sl_cap:.2f}x ATR)"
            return None

        tf_mins = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        max_tf_scale = Decimal(str(round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)))
        tp_tf_scale = Decimal(str(round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)))
        eff_max_sl_atr = (
            self.config.max_sl_atr
            if self.config.max_sl_atr is not None
            else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
        )
        atr_sl_cap = atr_dec * Decimal(str(eff_max_sl_atr))
        rprof = get_risk_profile(self.config.symbol)
        if self.config.sl_min_dist is not None:
            min_dist = max(
                Decimal(str(self.config.sl_min_dist)),
                atr_dec * Decimal(str(rprof.atr_floor_mult)),
            )
        else:
            min_dist = max(
                Decimal(str(rprof.abs_min_dist)),
                min(Decimal(str(rprof.min_dist)), atr_dec * Decimal(str(rprof.atr_floor_mult))),
            )
        if self.config.sl_max_dist is not None:
            max_dist = Decimal(str(self.config.sl_max_dist))
        else:
            max_dist = Decimal(str(rprof.max_dist)) * max_tf_scale
        try:
            hr = int(pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True).hour)
            if US_SESSION_HOURS_UTC[0] <= hr <= US_SESSION_HOURS_UTC[1]:
                max_dist *= US_SESSION_MAX_SL_MULT
                min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_dec * Decimal("0.95")))
        except Exception:
            pass
        max_dist = max(min_dist, min(max_dist, atr_sl_cap))

        if side == "buy":
            if stop >= entry:
                stop = entry - min_dist
            dist = entry - stop
            if dist < min_dist:
                stop = entry - min_dist
            elif dist > max_dist:
                stop = entry - max_dist
        else:
            if stop <= entry:
                stop = entry + min_dist
            dist = stop - entry
            if dist < min_dist:
                stop = entry + min_dist
            elif dist > max_dist:
                stop = entry + max_dist

        risk = abs(entry - stop)
        if risk <= 0:
            return None
        reward = risk * Decimal(str(self.config.primary_rr))
        tp_floor = (
            Decimal(str(self.config.tp_floor))
            if self.config.tp_floor is not None
            else Decimal(str(rprof.tp_floor)) * tp_tf_scale
        )
        tp_ceiling = (
            Decimal(str(self.config.tp_ceiling))
            if self.config.tp_ceiling is not None
            else Decimal(str(rprof.tp_ceiling)) * tp_tf_scale
        )
        reward = max(tp_floor, min(tp_ceiling, reward))
        target = entry + reward if side == "buy" else entry - reward
        return stop, target

    def _evaluate_closed_bar(
        self,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        latest_ts: pd.Timestamp,
        *,
        allow_open: bool = True,
    ) -> None:
        self._last_error = None
        macro_bias = determine_structure_bias(macro_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        self._bias = macro_bias
        self._setup_bias = determine_structure_bias(setup_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        self._trigger_bias = determine_structure_bias(trig_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        if macro_bias is None:
            self._latest_status = f"⏳ Chờ xu hướng {self.config.macro_tf}"
            return

        use_live = bool(self.config.live_mode and self.live_executor is not None)
        origin_tag = f"auto_{self.config.flow_id.lower()}"
        if use_live:
            live_store = getattr(self.live_executor, "store", None)
            open_pos = (
                [
                    p for p in live_store.get_open_positions()
                    if p.symbol.casefold() == self.config.symbol.casefold()
                    and live_store.get_position_origin(p.position_id) == origin_tag
                ]
                if live_store is not None
                else []
            )
        else:
            open_pos = [
                p for p in self.store.get_open_positions()
                if p.symbol.casefold() == self.config.symbol.casefold()
            ]
        if open_pos:
            mode_tag = "LIVE MT5" if use_live else "Paper"
            self._latest_status = f"🟢 [{mode_tag}] Đang giữ 1 vị thế ({open_pos[0].side.upper()})"
            return

        if self.config.poi_kind == "sfp_sweep":
            self._evaluate_sfp_sweep(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "ema_pullback":
            self._evaluate_ema_pullback(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "range_breakout":
            self._evaluate_range_breakout(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return

        if self.config.london_ny_only:
            trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
            bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
            if not (7 <= int(bar_close_utc.hour) < 20):
                self._latest_status = "🌙 Chờ phiên Âu–Mỹ (07:00–20:00 UTC)"
                return

        zones = detect_poi_zones_by_kind(setup_df, macro_bias, self.config.poi_kind, left=self.config.swing_left)
        if not zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} ({macro_bias.upper()}) trên {self.config.setup_tf}"
            return

        setup_delta = TIMEFRAMES.get(self.config.setup_tf, pd.Timedelta(minutes=45))
        zone_ttl = setup_delta * max(1, int(self.config.zone_ttl_bars))
        valid_zones = [
            z for z in zones
            if pd.Timestamp(z.formed_at) + setup_delta <= latest_ts
            and (latest_ts - (pd.Timestamp(z.formed_at) + setup_delta)) <= zone_ttl
        ]
        if not valid_zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} còn hạn"
            return

        # Loại bỏ triệt để mọi vùng đã bị bất kỳ nến Setup hoặc Trigger sau khi hình thành đóng cửa xuyên thủng
        setup_ts_arr = pd.to_datetime(setup_df["datetime"], utc=True)
        setup_cl_arr = setup_df["close"].to_numpy(float)
        trig_ts_arr = pd.to_datetime(trig_df["datetime"], utc=True)
        trig_cl_arr = trig_df["close"].to_numpy(float)

        def _is_zone_invalidated(cand_z: SMCZone) -> bool:
            z_ready = pd.to_datetime(cand_z.formed_at, utc=True) + setup_delta
            s_mask = setup_ts_arr >= z_ready
            if s_mask.any():
                s_closes = setup_cl_arr[s_mask.to_numpy()]
                if (cand_z.side == "buy" and (s_closes < cand_z.lower).any()) or (
                    cand_z.side == "sell" and (s_closes > cand_z.upper).any()
                ):
                    return True
            t_mask = trig_ts_arr >= z_ready
            if t_mask.any():
                t_closes = trig_cl_arr[t_mask.to_numpy()]
                if (cand_z.side == "buy" and (t_closes < cand_z.lower).any()) or (
                    cand_z.side == "sell" and (t_closes > cand_z.upper).any()
                ):
                    return True
            return False

        alive_zones = [cz for cz in valid_zones if not _is_zone_invalidated(cz)]
        if not alive_zones:
            last_z = valid_zones[-1]
            self._latest_status = f"❌ Vùng {self.config.poi_kind} [{last_z.lower:.2f}-{last_z.upper:.2f}] đã bị phá"
            return

        z = alive_zones[-1]
        z_start = pd.Timestamp(z.formed_at) + setup_delta

        # Kiểm tra retest trong cửa sổ N nến trigger gần nhất
        recent = trig_df.tail(max(1, int(self.config.retest_window_bars)))
        retested = False
        for _, row in recent.iterrows():
            ts_r = pd.Timestamp(row["datetime"])
            if ts_r < z_start:
                continue
            lo_r, hi_r = float(row["low"]), float(row["high"])
            if lo_r <= z.upper and hi_r >= z.lower:
                retested = True
                break

        if not retested:
            self._latest_status = f"👀 Chờ retest {self.config.poi_kind} [{z.lower:.2f}-{z.upper:.2f}] ({macro_bias.upper()})"
            return

        if not has_mss_displacement(
            trig_df.tail(45).reset_index(drop=True),
            z.side,
            displacement_atr=self.config.displacement_mult,
            swing_window=self.config.swing_left,
        ):
            self._latest_status = f"⚡ Đang retest [{z.lower:.2f}-{z.upper:.2f}], chờ MSS {self.config.trigger_tf}"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return
        last_close = float(trig_df.iloc[-1]["close"])
        last_open = float(trig_df.iloc[-1]["open"])
        chase = (last_close - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_close) / cur_atr
        if chase > self.config.max_chase_atr or abs(last_close - last_open) / cur_atr > self.config.max_mss_body_atr:
            self._latest_status = f"🛡️ Chặn đuổi giá tại {self.config.poi_kind}"
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ Tín hiệu trên nến cũ [{z.lower:.2f}-{z.upper:.2f}] — chờ nến đóng mới"
            return

        self._execute_entry(
            side=z.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_sfp_sweep(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        """Đánh giá mô hình Liquidity Sweep (SFP) clone từ Luồng 2 theo bộ khung & tham số riêng."""
        c_last_price = float(trig_df.iloc[-1]["close"])
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=3))
        confirmation_close = latest_ts + trig_delta
        ext_pools = liquidity_context.get_external_liquidity_pools(self.config.symbol, htf_frame=setup_df)
        req_pool_score, ctx_guard_note = liquidity_context.get_effective_min_pool_score(
            self.config.symbol, c_last_price, confirmation_close
        )
        if self.config.min_pool_score and self.config.min_pool_score > req_pool_score:
            req_pool_score = float(self.config.min_pool_score)
        sfp = find_standalone_sfp_sweep(
            frame_trigger=trig_df,
            bias=macro_bias,
            setup_frame=setup_df,
            macro_frame=macro_df,
            swing_left=self.config.swing_left,
            max_penetration_atr=self.config.max_penetration_atr,
            min_wick_body_ratio=self.config.min_wick_body_ratio,
            eqh_tolerance_atr=self.config.eqh_tolerance_atr,
            min_pool_score=req_pool_score,
            external_pools=ext_pools,
            min_penetration_atr=self.config.min_penetration_atr,
            allow_counter_setup=self.config.allow_counter_setup,
        )
        tier_tag = (
            f"[{sfp.liquidity_pool.tier.upper()} {sfp.liquidity_pool.score:.1f}đ] "
            if sfp.liquidity_pool
            else ""
        )
        target_kind = "SSL (đáy)" if macro_bias == "buy" else "BSL (đỉnh)"
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != macro_bias:
            guard_suffix = f" | Guard:{ctx_guard_note} (>={req_pool_score:.1f}đ)" if ctx_guard_note else f" (>={req_pool_score:.1f}đ)"
            if sfp.target_swing is not None:
                dist = abs(c_last_price - sfp.target_swing.price)
                lbl = f"{tier_tag}{sfp.liquidity_pool.name}" if sfp.liquidity_pool else target_kind
                self._latest_status = (
                    f"👀 Rình quét {lbl} {sfp.target_swing.price:.2f} "
                    f"(cách {dist:.2f} giá){guard_suffix}"
                )
            else:
                self._latest_status = (
                    f"🔍 Rình quét {target_kind} khung {self.config.setup_tf}/{self.config.macro_tf}{guard_suffix}"
                )
            return

        if self.config.exclude_htf_swing and sfp.liquidity_pool and "HTF Swing" in (sfp.liquidity_pool.name or ""):
            self._latest_status = f"🛡️ Bỏ qua {sfp.liquidity_pool.name} (chỉ bắt mốc cứng Map/Session)"
            return

        pool_info = f"{tier_tag}{sfp.liquidity_pool.name}" if sfp.liquidity_pool else target_kind
        if not allow_open or quote is None:
            self._latest_status = (
                f"⚡ SFP {pool_info} {sfp.swept_swing.price:.2f} trên nến cũ — chờ nến đóng mới"
            )
            return

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=latest_ts,
        )
        self._execute_entry(
            side=sfp.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_ema_pullback(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        """Trend Continuation EMA21 Pullback: Setup & Macro đồng thuận + giá hồi nông chạm EMA21 trên Trigger."""
        if self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        if len(trig_df) < 52:
            self._latest_status = f"⏳ Chờ đủ 52 nến {self.config.trigger_tf} tính EMA21/50"
            return

        closes = trig_df["close"].astype(float)
        ema21_s = closes.ewm(span=21, adjust=False).mean()
        ema50_s = closes.ewm(span=50, adjust=False).mean()
        e21 = float(ema21_s.iloc[-1])
        e50 = float(ema50_s.iloc[-1])
        prev_e21 = float(ema21_s.iloc[-2])
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if self.config.london_ny_only and not (7 <= int(bar_close_utc.hour) < 20):
            self._latest_status = f"🌙 Chờ phiên Âu–Mỹ (07:00–20:00 UTC) | EMA21={e21:.2f}"
            return

        row = trig_df.iloc[-1]
        prev = trig_df.iloc[-2]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)

        if macro_bias == "buy":
            if e21 <= e50:
                self._latest_status = f"⏳ Chờ EMA21 ({e21:.2f}) cắt lên EMA50 ({e50:.2f})"
                return
            touched = (l <= e21 + 0.15 * cur_atr) or (float(prev["low"]) <= prev_e21 + 0.15 * cur_atr)
            sig_ok = touched and c > o and c > e21 and (self.config.displacement_mult * cur_atr <= body <= self.config.max_mss_body_atr * cur_atr)
        else:
            if e21 >= e50:
                self._latest_status = f"⏳ Chờ EMA21 ({e21:.2f}) cắt xuống EMA50 ({e50:.2f})"
                return
            touched = (h >= e21 - 0.15 * cur_atr) or (float(prev["high"]) >= prev_e21 - 0.15 * cur_atr)
            sig_ok = touched and c < o and c < e21 and (self.config.displacement_mult * cur_atr <= body <= self.config.max_mss_body_atr * cur_atr)

        if not sig_ok:
            dist = abs(c - e21)
            self._latest_status = f"👀 Rình hồi EMA21 {e21:.2f} (cách {dist:.2f} giá, {macro_bias.upper()})"
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ EMA21 Pullback ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            return

        z = SMCZone(lower=l, upper=h, side=macro_bias, kind="ema_pullback", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_range_breakout(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        """Range Breakout: Phá biên N nến gần nhất thuận Macro Bias trong phiên Âu–Mỹ."""
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        lb = max(5, int(self.config.breakout_lookback))
        if len(trig_df) < lb + 5:
            self._latest_status = f"⏳ Chờ đủ {lb + 5} nến {self.config.trigger_tf}"
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        win = trig_df.iloc[-(lb + 1) : -1]
        hi_box = float(win["high"].max())
        lo_box = float(win["low"].min())
        if self.config.london_ny_only and not (7 <= int(bar_close_utc.hour) < 20):
            self._latest_status = f"🌙 Chờ phiên Âu–Mỹ | Box {lb} nến [{lo_box:.2f}–{hi_box:.2f}]"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        row = trig_df.iloc[-1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        prev_c = float(trig_df.iloc[-2]["close"])
        body = abs(c - o)

        if macro_bias == "buy":
            sig_ok = (
                prev_c <= hi_box
                and c > hi_box
                and (c - hi_box) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = hi_box
        else:
            sig_ok = (
                prev_c >= lo_box
                and c < lo_box
                and (lo_box - c) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = lo_box

        if not sig_ok:
            dist = abs(c - target_edge)
            self._latest_status = f"👀 Rình phá biên {lb} nến @ {target_edge:.2f} (cách {dist:.2f} giá, {macro_bias.upper()})"
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ Breakout {target_edge:.2f} ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            return

        z = SMCZone(lower=l, upper=h, side=macro_bias, kind="range_breakout", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _execute_entry(
        self,
        *,
        side: Bias,
        zone: SMCZone,
        quote: Quote,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        use_live: bool,
        origin_tag: str,
        adjust_tp_barriers: bool,
    ) -> None:
        """Kiểm tra giờ giao phiên, tính SL/TP (kèm HTF TP barrier nếu bật) và vào lệnh Paper/Live."""
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        hr_u, mn_u = int(quote_utc.hour), int(quote_utc.minute)
        in_rollover = hr_u >= DEAD_ROLLOVER_START_HOUR_UTC or (
            hr_u == DEAD_ROLLOVER_END_HOUR_UTC and mn_u < DEAD_ROLLOVER_END_MINUTE_UTC
        )
        if in_rollover:
            self._latest_status = "🛡️ Khóa giờ giao phiên giãn spread (04:00-07:30 VN)"
            return

        entry = entry_price(side, quote)
        sl_tp = self._compute_sl_tp(side, entry, zone, trig_df)
        if sl_tp is None:
            return
        stop, target = sl_tp

        if adjust_tp_barriers and len(trig_df) >= 14:
            try:
                trig_atr_val = float(atr(trig_df, period=14).iloc[-1])
                cand_risk = abs(entry - stop)
                if math.isfinite(trig_atr_val) and trig_atr_val > 0 and cand_risk > 0:
                    target = liquidity_context.adjust_tp_for_htf_barriers(
                        self.config.symbol,
                        side,
                        entry,
                        target,
                        trig_atr_val,
                        min_reward=cand_risk * Decimal("1.2"),
                        htf_frame=setup_df,
                    )
            except Exception as exc:
                logger.debug("[%s] adjust_tp_for_htf_barriers error: %s", self.config.flow_id, exc)

        try:
            if use_live:
                pos = self.live_executor.open_position_with_risk(
                    self.config.symbol, side, stop, target, origin=origin_tag
                )
                self._last_error = None
                self._latest_status = f"🚀 [LIVE MT5] Đã khớp {pos.side.upper()} @ {pos.entry_price} (SL={pos.stop_loss}, TP={pos.take_profit})"
                logger.info(
                    "🚀 [%s LIVE MT5] Mở lệnh THẬT %s %s (%s %s/%s/%s): Entry=%s, SL=%s, TP=%s",
                    self.config.flow_id, pos.side.upper(), pos.symbol, self.config.poi_kind,
                    self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf,
                    pos.entry_price, pos.stop_loss, pos.take_profit,
                )
            else:
                pos = self.service.open_position_with_risk(self.config.symbol, side, stop, target)
                self._last_error = None
                self._latest_status = f"✅ Đã khớp {pos.side.upper()} @ {pos.entry_price} (SL={pos.stop_loss}, TP={pos.take_profit})"
                logger.info(
                    "🧪 [%s PAPER] Mở lệnh %s %s (%s %s/%s/%s): Entry=%s, SL=%s, TP=%s",
                    self.config.flow_id, pos.side.upper(), pos.symbol, self.config.poi_kind,
                    self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf,
                    pos.entry_price, pos.stop_loss, pos.take_profit,
                )
        except Exception as exc:
            self._last_error = str(exc)
            self._latest_status = f"⚠️ Không mở được lệnh: {exc}"

    def snapshot(self, shared_live_ctx: dict[str, Any] | None = None) -> dict[str, Any]:
        use_live = bool(self.config.live_mode and self.live_executor is not None)
        origin_tag = f"auto_{self.config.flow_id.lower()}"
        if use_live:
            if shared_live_ctx is not None:
                acct_bal = float(shared_live_ctx["equity"])
                equity_val = acct_bal
                origins_map: dict[str, str] = shared_live_ctx["origins_map"]
                open_pos_rows = [
                    p for p in shared_live_ctx["all_open"]
                    if (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) == origin_tag
                ]
                history = [
                    t for t in shared_live_ctx["all_hist"]
                    if origins_map.get(t.position.position_id) == origin_tag
                ][:30]
            else:
                live_store = getattr(self.live_executor, "store", None)
                acct_bal = float(self.live_executor.current_equity()) if hasattr(self.live_executor, "current_equity") else float(self.store.get_account().balance)
                equity_val = acct_bal
                try:
                    all_open = self.live_executor.open_positions()
                except Exception:
                    all_open = []
                all_hist = live_store.get_history(limit=100) if live_store is not None else []
                origins_map = (
                    live_store.get_position_origins_bulk(
                        [str(p.get("position_id", "")) for p in all_open]
                        + [t.position.position_id for t in all_hist]
                    )
                    if live_store is not None and hasattr(live_store, "get_position_origins_bulk")
                    else {}
                )
                open_pos_rows = [
                    p for p in all_open
                    if (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) == origin_tag
                ]
                history = [
                    t for t in all_hist
                    if origins_map.get(t.position.position_id) == origin_tag
                ][:30]
        else:
            acct = self.store.get_account()
            acct_bal = float(acct.balance)
            equity_val = acct_bal
            try:
                equity_val = float(self.service.account_summary().equity)
            except Exception:
                pass
            try:
                open_pos_rows = self.service.open_positions()
            except Exception:
                open_pos_rows = [
                    {
                        "position_id": p.position_id,
                        "symbol": p.symbol,
                        "side": p.side,
                        "volume": str(p.volume),
                        "entry_price": str(p.entry_price),
                        "stop_loss": str(p.stop_loss),
                        "take_profit": str(p.take_profit),
                        "unrealized_pnl": None,
                    }
                    for p in self.store.get_open_positions()
                ]
            history = self.store.get_history(limit=30)
        wins = sum(1 for t in history if t.realized_pnl > 0)
        losses = sum(1 for t in history if t.realized_pnl < 0)
        realized = sum((float(t.realized_pnl) for t in history), 0.0)
        rprof = get_risk_profile(self.config.symbol)
        return {
            "flow_id": self.config.flow_id,
            "name": self.config.name,
            "poi_kind": self.config.poi_kind,
            "symbol": self.config.symbol,
            "enabled": self.config.enabled,
            "trigger_tf": self.config.trigger_tf,
            "setup_tf": self.config.setup_tf,
            "macro_tf": self.config.macro_tf,
            "displacement_mult": self.config.displacement_mult,
            "buffer_atr_mult": self.config.buffer_atr_mult,
            "swing_left": self.config.swing_left,
            "primary_rr": self.config.primary_rr,
            "max_chase_atr": self.config.max_chase_atr,
            "max_mss_body_atr": self.config.max_mss_body_atr,
            "zone_ttl_bars": self.config.zone_ttl_bars,
            "retest_window_bars": self.config.retest_window_bars,
            "min_penetration_atr": self.config.min_penetration_atr,
            "max_penetration_atr": self.config.max_penetration_atr,
            "min_wick_body_ratio": self.config.min_wick_body_ratio,
            "eqh_tolerance_atr": self.config.eqh_tolerance_atr,
            "allow_counter_setup": self.config.allow_counter_setup,
            "min_pool_score": self.config.min_pool_score,
            "exclude_htf_swing": self.config.exclude_htf_swing,
            "breakout_lookback": self.config.breakout_lookback,
            "london_ny_only": self.config.london_ny_only,
            "align_setup_bias": self.config.align_setup_bias,
            "buffer_cap_atr": self.config.buffer_cap_atr,
            "sl_min_dist": self.config.sl_min_dist,
            "sl_max_dist": self.config.sl_max_dist,
            "max_sl_atr": self.config.max_sl_atr,
            "max_sl_chase_atr": self.config.max_sl_chase_atr,
            "tp_floor": self.config.tp_floor,
            "tp_ceiling": self.config.tp_ceiling,
            "db_path": self.config.db_path,
            "live_mode": bool(self.config.live_mode),
            "live_available": self.live_executor is not None,
            "constants": {
                "effective_buffer_cap_atr": float(
                    self.config.buffer_cap_atr
                    if self.config.buffer_cap_atr is not None
                    else EFFECTIVE_BUFFER_CAP_ATR
                ),
                "trade_risk_pct": 2.0,
                "max_open_per_flow": 1,
                "break_even_trigger_r": 1.2,
                "sl_abs_min_dist": float(
                    self.config.sl_min_dist
                    if self.config.sl_min_dist is not None
                    else rprof.abs_min_dist
                ),
                "sl_min_dist": float(
                    self.config.sl_min_dist
                    if self.config.sl_min_dist is not None
                    else rprof.min_dist
                ),
                "sl_max_dist": float(
                    self.config.sl_max_dist
                    if self.config.sl_max_dist is not None
                    else rprof.max_dist
                ),
                "tp_floor": float(
                    self.config.tp_floor
                    if self.config.tp_floor is not None
                    else rprof.tp_floor
                ),
                "tp_ceiling": float(
                    self.config.tp_ceiling
                    if self.config.tp_ceiling is not None
                    else rprof.tp_ceiling
                ),
                "us_session_hours_utc": f"{US_SESSION_HOURS_UTC[0]:02d}:00-{US_SESSION_HOURS_UTC[1]:02d}:00 UTC",
                "us_session_max_sl_mult": float(US_SESSION_MAX_SL_MULT),
                "dead_rollover_utc": f"{DEAD_ROLLOVER_START_HOUR_UTC:02d}:00-{DEAD_ROLLOVER_END_HOUR_UTC:02d}:{DEAD_ROLLOVER_END_MINUTE_UTC:02d} UTC",
                "antitrap_shield": False,
                "news_blackout": False,
            },
            "bias": self._bias,
            "macro_bias": self._bias,
            "setup_bias": self._setup_bias,
            "trigger_bias": self._trigger_bias,
            "status": self._latest_status,
            "last_error": self._last_error,
            "balance": round(acct_bal, 2),
            "equity": round(equity_val, 2),
            "open_count": len(open_pos_rows),
            "closed_count": len(history),
            "wins": wins,
            "losses": losses,
            "realized_pnl": round(realized, 2),
            "open_positions": open_pos_rows,
            "history": [
                {
                    "symbol": t.position.symbol,
                    "side": t.position.side,
                    "entry_price": str(t.position.entry_price),
                    "exit_price": str(t.exit_price),
                    "reason": t.reason,
                    "realized_pnl": float(t.realized_pnl),
                    "closed_at_msc": t.closed_at_msc,
                }
                for t in history
            ],
        }


class ExperimentalFlowManager:
    """Quản lý tách biệt 6 luồng XAUUSDc (L4, L5, L7, L8, L9, L10) và 3 luồng BTCUSDc (B3, B4, B5)."""

    def __init__(
        self,
        market_data: MT5MarketDataService,
        settings: Settings,
        config_path: Path | None = None,
        btc_config_path: Path | None = None,
        live_executor: Any | None = None,
    ) -> None:
        self.market_data = market_data
        self.settings = settings
        self._single_custom_config = config_path is not None and btc_config_path is None
        self.config_path = config_path or EXPERIMENTAL_CONFIG_PATH
        self.btc_config_path = btc_config_path or BTC_FLOWS_CONFIG_PATH
        self.live_executor = live_executor
        self._last_config_mtime: tuple[float, float] = self._current_mtimes()
        self.runners: dict[str, ExperimentalFlowRunner] = {}
        overrides = self._load_overrides()
        for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            ov = overrides.get(base_cfg.flow_id, {})
            merged = ExperimentalFlowConfig(
                flow_id=base_cfg.flow_id,
                name=str(ov.get("name", base_cfg.name)),
                poi_kind=str(ov.get("poi_kind", base_cfg.poi_kind)),
                symbol=str(ov.get("symbol", base_cfg.symbol)),
                enabled=bool(ov.get("enabled", base_cfg.enabled)),
                trigger_tf=str(ov.get("trigger_tf", base_cfg.trigger_tf)),
                setup_tf=str(ov.get("setup_tf", base_cfg.setup_tf)),
                macro_tf=str(ov.get("macro_tf", base_cfg.macro_tf)),
                displacement_mult=float(ov.get("displacement_mult", base_cfg.displacement_mult)),
                buffer_atr_mult=float(ov.get("buffer_atr_mult", base_cfg.buffer_atr_mult)),
                swing_left=int(ov.get("swing_left", base_cfg.swing_left)),
                primary_rr=float(ov.get("primary_rr", base_cfg.primary_rr)),
                max_chase_atr=float(ov.get("max_chase_atr", base_cfg.max_chase_atr)),
                max_mss_body_atr=float(ov.get("max_mss_body_atr", base_cfg.max_mss_body_atr)),
                zone_ttl_bars=int(ov.get("zone_ttl_bars", base_cfg.zone_ttl_bars)),
                retest_window_bars=int(ov.get("retest_window_bars", base_cfg.retest_window_bars)),
                min_penetration_atr=float(ov.get("min_penetration_atr", base_cfg.min_penetration_atr)),
                max_penetration_atr=float(ov.get("max_penetration_atr", base_cfg.max_penetration_atr)),
                min_wick_body_ratio=float(ov.get("min_wick_body_ratio", base_cfg.min_wick_body_ratio)),
                eqh_tolerance_atr=float(ov.get("eqh_tolerance_atr", base_cfg.eqh_tolerance_atr)),
                allow_counter_setup=bool(ov.get("allow_counter_setup", base_cfg.allow_counter_setup)),
                min_pool_score=float(ov.get("min_pool_score", base_cfg.min_pool_score)),
                exclude_htf_swing=bool(ov.get("exclude_htf_swing", base_cfg.exclude_htf_swing)),
                breakout_lookback=int(ov.get("breakout_lookback", base_cfg.breakout_lookback)),
                london_ny_only=bool(ov.get("london_ny_only", base_cfg.london_ny_only)),
                align_setup_bias=bool(ov.get("align_setup_bias", base_cfg.align_setup_bias)),
                buffer_cap_atr=(
                    float(ov["buffer_cap_atr"])
                    if ov.get("buffer_cap_atr") is not None
                    else base_cfg.buffer_cap_atr
                ),
                sl_min_dist=(
                    float(ov["sl_min_dist"])
                    if ov.get("sl_min_dist") is not None
                    else base_cfg.sl_min_dist
                ),
                sl_max_dist=(
                    float(ov["sl_max_dist"])
                    if ov.get("sl_max_dist") is not None
                    else base_cfg.sl_max_dist
                ),
                max_sl_atr=(
                    float(ov["max_sl_atr"])
                    if ov.get("max_sl_atr") is not None
                    else base_cfg.max_sl_atr
                ),
                max_sl_chase_atr=(
                    float(ov["max_sl_chase_atr"])
                    if ov.get("max_sl_chase_atr") is not None
                    else base_cfg.max_sl_chase_atr
                ),
                tp_floor=(
                    float(ov["tp_floor"])
                    if ov.get("tp_floor") is not None
                    else base_cfg.tp_floor
                ),
                tp_ceiling=(
                    float(ov["tp_ceiling"])
                    if ov.get("tp_ceiling") is not None
                    else base_cfg.tp_ceiling
                ),
                db_path=str(ov.get("db_path", base_cfg.db_path)),
                initial_balance=float(ov.get("initial_balance", base_cfg.initial_balance)),
                live_mode=bool(ov.get("live_mode", base_cfg.live_mode)),
            )
            self.runners[merged.flow_id] = ExperimentalFlowRunner(
                merged, market_data, settings, live_executor=live_executor
            )

    def _current_mtimes(self) -> tuple[float, float]:
        m1 = os.path.getmtime(self.config_path) if self.config_path.exists() else -1.0
        if self._single_custom_config:
            return (m1, -1.0)
        m2 = os.path.getmtime(self.btc_config_path) if self.btc_config_path.exists() else -1.0
        return (m1, m2)

    async def recover_all(self) -> None:
        for runner in self.runners.values():
            await runner.recover()

    def process_tick(self, quote: Quote) -> None:
        for runner in self.runners.values():
            runner.process_tick(quote)

    def warm_up(self, symbol: str, closed_frames: dict[str, pd.DataFrame]) -> None:
        for runner in self.runners.values():
            runner.warm_up(symbol, closed_frames)

    def close_position(self, flow_id: str, position_id: str) -> Any:
        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise ValueError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        if runner.config.live_mode and runner.live_executor is not None:
            return runner.live_executor.close_position(position_id)
        return runner.service.close_position(position_id)

    def _load_overrides(self) -> dict[str, dict[str, Any]]:
        paths = (self.config_path,) if self._single_custom_config else (self.config_path, self.btc_config_path)
        merged: dict[str, dict[str, Any]] = {}
        for p in paths:
            try:
                if p.exists():
                    raw = json.loads(p.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        for k, v in raw.items():
                            if isinstance(v, dict):
                                merged[str(k).upper()] = v
            except Exception:
                pass
        return merged

    def _save_overrides(self) -> None:
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        if self._single_custom_config:
            payload = {fid: asdict(r.config) for fid, r in self.runners.items()}
            self.config_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        else:
            xau_payload = {
                fid: asdict(r.config)
                for fid, r in self.runners.items()
                if fid in XAU_FLOW_IDS
            }
            btc_payload = {
                fid: asdict(r.config)
                for fid, r in self.runners.items()
                if fid in BTC_FLOW_IDS
            }
            self.config_path.write_text(json.dumps(xau_payload, indent=2, ensure_ascii=False), encoding="utf-8")
            self.btc_config_path.parent.mkdir(parents=True, exist_ok=True)
            self.btc_config_path.write_text(json.dumps(btc_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        try:
            self._last_config_mtime = self._current_mtimes()
        except OSError:
            pass

    def sync_from_disk_if_changed(self) -> bool:
        """Tự động nạp lại `experimental_flows_config.json` & `btc_flows_config.json` khi file trên ổ đĩa thay đổi."""
        try:
            mtimes = self._current_mtimes()
            if mtimes == (-1.0, -1.0) or mtimes == self._last_config_mtime:
                return False
            overrides = self._load_overrides()
            self._last_config_mtime = mtimes
            changed = False
            for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
                runner = self.runners.get(base_cfg.flow_id)
                if runner is None:
                    continue
                ov = overrides.get(base_cfg.flow_id)
                if not isinstance(ov, dict):
                    continue
                base_dict = asdict(base_cfg)
                merged_dict = {**base_dict, **{k: v for k, v in ov.items() if k in base_dict}}
                new_cfg = ExperimentalFlowConfig(**merged_dict)
                if new_cfg != runner.config:
                    runner.config = new_cfg
                    changed = True
            return changed
        except Exception as exc:
            logger.debug("Lỗi hot-reload cấu hình luồng chuyên biệt: %s", exc)
            return False

    def required_timeframes(self, symbol: str) -> set[str]:
        tfs: set[str] = set()
        for runner in self.runners.values():
            if runner.config.enabled and runner.config.symbol.casefold() == symbol.strip().casefold():
                tfs |= runner.required_timeframes()
        return tfs

    def on_quote(self, quote: Quote, closed_frames: dict[str, pd.DataFrame]) -> None:
        self.sync_from_disk_if_changed()
        for runner in self.runners.values():
            runner.on_quote(quote, closed_frames)

    def update_flow_config(self, flow_id: str, **updates: Any) -> dict[str, Any]:
        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise ValueError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        cfg = runner.config
        if updates.get("enabled") is not None:
            cfg.enabled = bool(updates["enabled"])
        if updates.get("live_mode") is not None:
            next_live = bool(updates["live_mode"])
            if next_live and runner.live_executor is None:
                raise ValueError(f"{fid}: Chưa bật chế độ Live MT5 trên server.")
            cfg.live_mode = next_live
        if updates.get("symbol"):
            cfg.symbol = str(updates["symbol"]).strip()
        if updates.get("trigger_tf"):
            tf = str(updates["trigger_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported trigger_tf: {tf!r}")
            cfg.trigger_tf = tf
        if updates.get("setup_tf"):
            tf = str(updates["setup_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported setup_tf: {tf!r}")
            cfg.setup_tf = tf
        if updates.get("macro_tf"):
            tf = str(updates["macro_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported macro_tf: {tf!r}")
            cfg.macro_tf = tf
        if TIMEFRAMES[cfg.trigger_tf] >= TIMEFRAMES[cfg.setup_tf]:
            raise ValueError(f"{fid}: Trigger TF ({cfg.trigger_tf}) phải nhỏ hơn Setup TF ({cfg.setup_tf}).")
        if TIMEFRAMES[cfg.setup_tf] > TIMEFRAMES[cfg.macro_tf]:
            raise ValueError(f"{fid}: Setup TF ({cfg.setup_tf}) phải <= Macro TF ({cfg.macro_tf}).")
        if updates.get("displacement_mult") is not None:
            cfg.displacement_mult = round(float(updates["displacement_mult"]), 2)
        if updates.get("buffer_atr_mult") is not None:
            cfg.buffer_atr_mult = round(float(updates["buffer_atr_mult"]), 2)
        if updates.get("swing_left") is not None:
            cfg.swing_left = max(1, int(updates["swing_left"]))
        if updates.get("primary_rr") is not None:
            cfg.primary_rr = round(float(updates["primary_rr"]), 2)
        if updates.get("max_chase_atr") is not None:
            cfg.max_chase_atr = round(float(updates["max_chase_atr"]), 2)
        if updates.get("max_mss_body_atr") is not None:
            cfg.max_mss_body_atr = round(float(updates["max_mss_body_atr"]), 2)
        if updates.get("zone_ttl_bars") is not None:
            cfg.zone_ttl_bars = max(1, int(updates["zone_ttl_bars"]))
        if updates.get("retest_window_bars") is not None:
            cfg.retest_window_bars = max(1, int(updates["retest_window_bars"]))
        if updates.get("min_penetration_atr") is not None:
            cfg.min_penetration_atr = round(float(updates["min_penetration_atr"]), 3)
        if updates.get("max_penetration_atr") is not None:
            cfg.max_penetration_atr = round(float(updates["max_penetration_atr"]), 2)
        if updates.get("min_wick_body_ratio") is not None:
            cfg.min_wick_body_ratio = round(float(updates["min_wick_body_ratio"]), 2)
        if updates.get("eqh_tolerance_atr") is not None:
            cfg.eqh_tolerance_atr = round(float(updates["eqh_tolerance_atr"]), 3)
        if updates.get("allow_counter_setup") is not None:
            cfg.allow_counter_setup = bool(updates["allow_counter_setup"])
        if updates.get("min_pool_score") is not None:
            cfg.min_pool_score = round(float(updates["min_pool_score"]), 2)
        if updates.get("exclude_htf_swing") is not None:
            cfg.exclude_htf_swing = bool(updates["exclude_htf_swing"])
        if updates.get("breakout_lookback") is not None:
            cfg.breakout_lookback = max(5, int(updates["breakout_lookback"]))
        if updates.get("london_ny_only") is not None:
            cfg.london_ny_only = bool(updates["london_ny_only"])
        if updates.get("align_setup_bias") is not None:
            cfg.align_setup_bias = bool(updates["align_setup_bias"])
        for opt_fld in (
            "buffer_cap_atr",
            "sl_min_dist",
            "sl_max_dist",
            "max_sl_atr",
            "max_sl_chase_atr",
            "tp_floor",
            "tp_ceiling",
        ):
            if opt_fld in updates and updates[opt_fld] is not None:
                setattr(cfg, opt_fld, round(float(updates[opt_fld]), 4))
        runner._last_trigger_at = None
        self._save_overrides()
        return runner.snapshot()

    def status_all(self) -> dict[str, Any]:
        self.sync_from_disk_if_changed()
        shared_live_ctx: dict[str, Any] | None = None
        if self.live_executor is not None and any(r.config.live_mode for r in self.runners.values()):
            live_store = getattr(self.live_executor, "store", None)
            try:
                eq = float(self.live_executor.current_equity()) if hasattr(self.live_executor, "current_equity") else 0.0
            except Exception:
                eq = 0.0
            try:
                all_open = self.live_executor.open_positions()
            except Exception:
                all_open = []
            all_hist = live_store.get_history(limit=100) if live_store is not None else []
            if live_store is not None and hasattr(live_store, "get_position_origins_bulk"):
                origins_map = live_store.get_position_origins_bulk(
                    [str(p.get("position_id", "")) for p in all_open]
                    + [t.position.position_id for t in all_hist]
                )
            else:
                origins_map = {}
            shared_live_ctx = {
                "equity": eq,
                "all_open": all_open,
                "all_hist": all_hist,
                "origins_map": origins_map,
            }
        return {
            "flows": [r.snapshot(shared_live_ctx=shared_live_ctx) for r in self.runners.values()],
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }

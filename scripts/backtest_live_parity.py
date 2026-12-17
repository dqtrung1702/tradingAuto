"""Backtest đối chiếu Continuous-History 1:1 Signal & Tick-Lifecycle Parity cho đội hình đa mã & đa luồng.

Phạm vi: Mô phỏng chuỗi lịch sử liên tục với vật lý khớp lệnh & vòng đời vị thế 1:1 theo runtime
(`app/smc_auto.py`, `app/live_trading.py`, `app/experimental_flows.py`, `app/smc_risk.py`);
không mô phỏng các sự kiện vận hành ngoài thị trường (dừng/khởi động lại app giữa phiên, thao tác đổi mode
hoặc trạng thái vị thế đã tồn tại sẵn trong DB khi khởi động):
  1. Dữ liệu Tick thật (`data/parquet_ticks/<SYMBOL>/*.parquet` với `bid`, `ask`, `time_msc`) — tự động fallback sang nến con `1min`/`3min` nhân quả 4 điểm (`O->L->H->C` / `O->H->L->C` + `Ask = Bid + spread`) nếu ngoài vùng lưu trữ tick.
  2. Điểm vào lệnh (`entry_price`): `BUY` khớp tại `Ask` (+ slippage khi fallback OHLCV), `SELL` khớp tại `Bid`; thoát lệnh `BUY` theo `Bid`, `SELL` theo `Ask`.
  3. Công thức SL & TP khớp từng dòng code Live:
     - `retest_window = max(6, swing_left * 3)`, `include_zone_edge` tách riêng cho `L2` vs `L1 / L3..L10`.
     - Đủ `max_tf_scale`, `tp_tf_scale`, `min_dist = max(abs_min, min(min_dist, atr * atr_floor_mult))`, Phiên Mỹ `14 <= hour_utc <= 21` nhân `1.25x` dựa trên giờ mở nến Trigger.
     - `L1` & `L2` gọi `_select_target` quét bể thanh khoản đối diện `[1.5R, 2.5R]` (`Setup -> Macro -> Trigger`) + `target_swing` cho `L2`; `L2` & `L8` gọi `adjust_tp_for_htf_barriers`.
  4. Quản trị vòng đời lệnh theo từng Tick giống hệt `live_trading.py`:
     - Break-Even tại `+1.2R` (`entry ± be_offset`).
     - Khiên Tin Đỏ (`check_pre_news_shield`): kéo SL về Hòa vốn sớm từ `+0.35R` trong cửa sổ tin Tier-1.
     - Vùng sát TP (`>= 85% TP`, throttle 10s): tính đúng `volume` theo rủi ro `2%` (`CENT_SYMBOL_SPECS`), gọi `check_momentum_tp_extension` + chốt lời từng phần `50%` (`compute_partial_close_volume` khi `lot >= 0.02`) + khóa lãi SL / nới TP tối đa 3 nấc; nếu hụt xung lực thì gọi `check_defensive_profit_lock` khóa `38% TP`.
  5. Luồng 1 V2 stateful `3-Zone Institutional POI Stack`: giữ đúng dung sai xóa vùng `0.35 * ATR_trig`, thăng hạng `retest` trên cả Setup lẫn Trigger và hủy `runaway > 4.5 * ATR_trig`.
"""

from __future__ import annotations

import argparse
import bisect
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from portfolio_replay import format_replay_report, replay_portfolio  # noqa: E402
from app.config import get_settings
from app.configs import (
    BE_TRIGGER_RR,
    BUILDER_VERSION,
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    EFFECTIVE_BUFFER_CAP_ATR,
    L1_ALLOW_SFP_WITHOUT_MSS,
    L1_DISCOUNT_PULLBACK_CAP,
    L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    L1_MAX_PRIOR_TOUCHES,
    L1_POI_STACK_SIZE,
    L1_REJECT_DEEP_MITIGATED,
    L1_RETEST_BREATHING_ATR,
    L1_SFP_NEAR_POI_ATR,
    LIVE_SFP_TRIGGER,
    LIVE_SYMBOLS,
    LONDON_NY_SESSION_END_HOUR_UTC,
    LONDON_NY_SESSION_START_HOUR_UTC,
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    REGIME_ATR_WINDOW_BARS_15M,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TRADE_RISK_FRACTION,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    core_slot_flow_id,
    core_slot_matching_origins,
    core_slot_paper_db_relpath,
    get_risk_profile,
    get_symbol_profile,
    resolve_dynamic_sl_tp_bounds,
    symbol_short_prefix,
)
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    TIMEFRAMES,
    in_session_window,
    resolve_effective_flow_configs,
)
from app.indicators import atr, wilder_rsi
from app.liquidity import LiquidityPool, Zone, build_pools_for_frame
from app import liquidity_context
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.paper_trading import SymbolSpec
from app.effective_config import resolve_effective_config_snapshot
from app.flow_storage_identity import resolve_flow_db_path, resolve_flow_storage_identity
from app.lifecycle_contract import (
    ACTION_DEFENSIVE_LOCK,
    ACTION_EXTEND,
    EVENT_BE_ARMED,
    EVENT_DEFENSIVE_LOCK,
    EVENT_ENTRY,
    EVENT_EXIT_SL,
    EVENT_EXIT_TP,
    EVENT_OPEN,
    EVENT_PARTIAL_CLOSE,
    EVENT_PRE_NEWS_BE,
    EVENT_TP_EXTEND,
    decide_near_tp_action,
)
from app.smc_risk import (
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_defensive_profit_lock,
    check_momentum_tp_extension,
    classify_close_outcome,
    compute_partial_close_volume,
    size_volume_for_risk,
)
from app.smc_strategy import (
    SMCZone,
    allowed_l1_zone_kinds,
    check_sfp_sweep_trigger,
    check_smart_antitrap_shield,
    confirmed_swings,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_fvgs,
    find_institutional_pois,
    find_liquidity_pools,
    find_order_blocks,
    find_standalone_sfp_sweep,
    has_mss_displacement,
)
from app.symbol_specs import CENT_SYMBOL_SPECS

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


@dataclass
class SimTrade:
    symbol: str
    flow_id: str
    entry_utc: pd.Timestamp
    exit_utc: pd.Timestamp
    side: str
    entry: float
    sl: float
    final_sl: float
    tp: float
    final_tp: float
    exit_px: float
    risk: float
    volume: float
    outcome: str
    r_mult: float
    note: str = ""
    lifecycle_note: str = ""
    tick_exact: bool = False


class SymbolPriceStream:
    """Luồng giá độ phân giải Tick thật (`parquet_ticks`) kết hợp fallback OHLCV nhân quả 4 điểm."""

    def __init__(
        self,
        symbol: str,
        frames: dict[str, pd.DataFrame],
        start_utc: pd.Timestamp,
        parquet_dir: Path,
    ) -> None:
        self.symbol = symbol
        self.rp = get_risk_profile(symbol)
        self.tick_msc = np.empty(0, dtype=np.int64)
        self.tick_bid = np.empty(0, dtype=np.float64)
        self.tick_ask = np.empty(0, dtype=np.float64)
        self._load_ticks(parquet_dir, start_utc)

        self.sub_msc = np.empty(0, dtype=np.int64)
        self.sub_bid = np.empty(0, dtype=np.float64)
        self.sub_ask = np.empty(0, dtype=np.float64)
        self._build_subbar_fallback(frames, start_utc)

    def _load_ticks(self, parquet_dir: Path, start_utc: pd.Timestamp) -> None:
        sym_dir = parquet_dir / self.symbol.strip().upper()
        if not sym_dir.exists():
            return
        min_date = (start_utc - pd.Timedelta(days=2)).strftime("%Y%m%d")
        parts: list[pd.DataFrame] = []
        for fp in sorted(sym_dir.glob("*.parquet")):
            stem = fp.stem[:8]
            if stem.isdigit() and stem < min_date:
                continue
            try:
                df = pd.read_parquet(fp, columns=["time_msc", "bid", "ask"])
                if not df.empty:
                    parts.append(df)
            except Exception:
                continue
        if not parts:
            return
        merged = pd.concat(parts, ignore_index=True).sort_values("time_msc", kind="mergesort")
        self.tick_msc = merged["time_msc"].to_numpy(dtype=np.int64)
        self.tick_bid = merged["bid"].to_numpy(dtype=np.float64)
        self.tick_ask = merged["ask"].to_numpy(dtype=np.float64)

    def _build_subbar_fallback(self, frames: dict[str, pd.DataFrame], start_utc: pd.Timestamp) -> None:
        cut = start_utc - pd.Timedelta(days=1)
        # Ghép phân tầng từ mịn nhất (1min -> 3min -> 5min -> 9min -> 15min -> 1h) để phủ kín cả lịch sử xa lẫn mới nhất
        covered_ranges: list[tuple[int, int]] = []
        msc_chunks: list[np.ndarray] = []
        bid_chunks: list[np.ndarray] = []

        for tf in ("1min", "3min", "5min", "9min", "15min", "1h"):
            cand = frames.get(tf, pd.DataFrame())
            if cand is None or cand.empty:
                continue
            dt_ser = pd.to_datetime(cand["datetime"], utc=True)
            sub = cand[dt_ser >= cut].sort_values("datetime").reset_index(drop=True)
            if sub.empty:
                continue
            tf_ms = int(TIMEFRAMES.get(tf, pd.Timedelta(minutes=1)).total_seconds() * 1000)
            base_ms = (pd.to_datetime(sub["datetime"], utc=True).astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
            if covered_ranges:
                keep_mask = np.ones(len(base_ms), dtype=bool)
                for c_st, c_en in covered_ranges:
                    keep_mask &= (base_ms + tf_ms <= c_st) | (base_ms >= c_en)
                if not keep_mask.any():
                    continue
                sub = sub.iloc[np.nonzero(keep_mask)[0]].reset_index(drop=True)
                base_ms = base_ms[keep_mask]

            step_ms = max(1, tf_ms // 4)
            o_arr = sub["open"].to_numpy(dtype=np.float64)
            h_arr = sub["high"].to_numpy(dtype=np.float64)
            l_arr = sub["low"].to_numpy(dtype=np.float64)
            c_arr = sub["close"].to_numpy(dtype=np.float64)
            n = len(sub)
            m_c = np.empty(n * 4, dtype=np.int64)
            b_c = np.empty(n * 4, dtype=np.float64)
            bull = c_arr >= o_arr
            m_c[0::4] = base_ms + 100
            m_c[1::4] = base_ms + step_ms
            m_c[2::4] = base_ms + step_ms * 2
            m_c[3::4] = base_ms + tf_ms - 100
            b_c[0::4] = o_arr
            b_c[1::4] = np.where(bull, l_arr, h_arr)
            b_c[2::4] = np.where(bull, h_arr, l_arr)
            b_c[3::4] = c_arr
            msc_chunks.append(m_c)
            bid_chunks.append(b_c)
            covered_ranges.append((int(base_ms[0]), int(base_ms[-1]) + tf_ms))

        if not msc_chunks:
            return
        all_m = np.concatenate(msc_chunks)
        all_b = np.concatenate(bid_chunks)
        order = np.argsort(all_m, kind="mergesort")
        self.sub_msc = all_m[order]
        self.sub_bid = all_b[order]
        self.sub_ask = self.sub_bid + float(self.rp.spread_cost)

    def data_quality_summary(self, start_utc: pd.Timestamp, *, is_24_7: bool = False) -> dict[str, Any]:
        """Thống kê độ phủ & khoảng đứt dữ liệu tick thực tế (`> 120s` trong phiên) từ `start_utc`."""
        start_msc = int(start_utc.timestamp() * 1000)
        if len(self.tick_msc) == 0:
            return {
                "symbol": self.symbol,
                "tick_count": 0,
                "tick_first_utc": None,
                "tick_last_utc": None,
                "max_intraday_tick_gap_sec": None,
                "stale_gaps_gt_120s_count": 0,
                "has_tick_data": False,
                "quality_warning": "no_ticks_ohlc_fallback_only",
            }
        i0 = int(np.searchsorted(self.tick_msc, start_msc, side="left"))
        sub = self.tick_msc[i0:]
        if len(sub) == 0:
            return {
                "symbol": self.symbol,
                "tick_count": 0,
                "tick_first_utc": None,
                "tick_last_utc": None,
                "max_intraday_tick_gap_sec": None,
                "stale_gaps_gt_120s_count": 0,
                "has_tick_data": False,
                "quality_warning": "no_ticks_in_window_ohlc_fallback_only",
            }
        diffs_sec = np.diff(sub).astype(np.float64) / 1000.0
        intraday = diffs_sec[diffs_sec <= 6 * 3600.0] if (not is_24_7 and len(diffs_sec) > 0) else diffs_sec
        max_gap = float(np.max(intraday)) if len(intraday) > 0 else 0.0
        stale_cnt = int(np.sum(intraday > 120.0)) if len(intraday) > 0 else 0
        warn = f"{stale_cnt} intraday tick gaps > 120s (max={max_gap:.1f}s)" if stale_cnt > 0 else None
        return {
            "symbol": self.symbol,
            "tick_count": int(len(sub)),
            "tick_first_utc": datetime.fromtimestamp(int(sub[0]) / 1000.0, tz=timezone.utc).isoformat(),
            "tick_last_utc": datetime.fromtimestamp(int(sub[-1]) / 1000.0, tz=timezone.utc).isoformat(),
            "max_intraday_tick_gap_sec": round(max_gap, 1),
            "stale_gaps_gt_120s_count": stale_cnt,
            "has_tick_data": True,
            "quality_warning": warn,
        }

    def resolve_entry(self, side: str, bar_close: pd.Timestamp, bar_close_bid: float) -> tuple[float, int, bool]:
        """Trả (entry_price, fill_time_msc, used_real_tick)."""
        close_msc = int(bar_close.timestamp() * 1000)
        retry_ms = int(QUOTE_FRESHNESS_RETRY_SECONDS * 1000)
        if len(self.tick_msc) > 0:
            idx = int(np.searchsorted(self.tick_msc, close_msc, side="left"))
            if idx < len(self.tick_msc) and (self.tick_msc[idx] - close_msc) <= retry_ms:
                px = float(self.tick_ask[idx]) if side == "buy" else float(self.tick_bid[idx])
                return _snap_float(self.symbol, px), int(self.tick_msc[idx]), True
        slip = float(self.rp.slippage_cost)
        px = (bar_close_bid + float(self.rp.spread_cost) + slip) if side == "buy" else (bar_close_bid - slip)
        return _snap_float(self.symbol, px), close_msc, False

    def slice_after(self, start_msc: int, max_days: int = 7) -> tuple[np.ndarray, np.ndarray, np.ndarray, bool]:
        """Trả mảng view (time_msc, bid, ask, is_real_tick) giới hạn cửa sổ `max_days` từ sau thời điểm khớp lệnh."""
        horizon_msc = start_msc + max_days * 86_400_000
        if len(self.tick_msc) > 0:
            i_tk = int(np.searchsorted(self.tick_msc, start_msc, side="right"))
            if i_tk < len(self.tick_msc) and (self.tick_msc[i_tk] - start_msc) <= 120_000:
                i_end = int(np.searchsorted(self.tick_msc, horizon_msc, side="right"))
                return self.tick_msc[i_tk:i_end], self.tick_bid[i_tk:i_end], self.tick_ask[i_tk:i_end], True
        if len(self.sub_msc) > 0:
            i_sb = int(np.searchsorted(self.sub_msc, start_msc, side="right"))
            i_end = int(np.searchsorted(self.sub_msc, horizon_msc, side="right"))
            return self.sub_msc[i_sb:i_end], self.sub_bid[i_sb:i_end], self.sub_ask[i_sb:i_end], False
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64), np.empty(0, dtype=np.float64), False


def _symbol_spec(symbol: str) -> SymbolSpec:
    raw = CENT_SYMBOL_SPECS.get(symbol)
    if raw is None:
        for k, v in CENT_SYMBOL_SPECS.items():
            if k.upper() == symbol.strip().upper():
                raw = v
                break
    if raw is None:
        raw = CENT_SYMBOL_SPECS["EURUSDc"]
    return SymbolSpec(
        symbol=raw["name"],
        digits=int(raw["digits"]),
        tick_size=Decimal(str(raw["trade_tick_size"])),
        volume_min=Decimal(str(raw["volume_min"])),
        volume_max=Decimal(str(raw["volume_max"])),
        volume_step=Decimal(str(raw["volume_step"])),
        contract_size=Decimal(str(raw["trade_contract_size"])),
        currency_base=str(raw["currency_base"]),
        currency_profit=str(raw["currency_profit"]),
        currency_margin=str(raw["currency_margin"]),
        trade_calc_mode=int(raw.get("trade_calc_mode", 0)),
    )


def _snap_dec(symbol: str, val: Decimal) -> Decimal:
    spec = _symbol_spec(symbol)
    if spec.tick_size <= 0:
        return val
    steps = (val / spec.tick_size).quantize(Decimal("1"))
    return (steps * spec.tick_size).quantize(spec.tick_size)


def _snap_float(symbol: str, val: float) -> float:
    return float(_snap_dec(symbol, Decimal(str(round(val, 8)))))


def _estimate_position_volume(symbol: str, side: str, entry: float, sl: float, *, live_cent_mode: bool, equity_raw: float = 4000.0) -> Decimal:
    spec = _symbol_spec(symbol)
    risk_eq = Decimal(str(equity_raw)) / (Decimal("100") if live_cent_mode else Decimal("1"))
    prof_to_usd = Decimal("1") / Decimal(str(max(entry, 1.0))) if "JPY" in symbol.upper() else Decimal("1")
    try:
        return size_volume_for_risk(
            side=side,  # type: ignore[arg-type]
            entry=_snap_dec(symbol, Decimal(str(entry))),
            stop_loss=_snap_dec(symbol, Decimal(str(sl))),
            equity=risk_eq,
            risk_fraction=TRADE_RISK_FRACTION,
            spec=spec,
            profit_to_usd=prof_to_usd,
        )
    except Exception:
        return spec.volume_min


def _precompute_news_windows_msc(symbol: str) -> list[tuple[int, int, str]]:
    """Đọc sẵn các cửa sổ `news_blackout_windows` áp dụng cho `symbol` thành `(start_msc, end_msc, title)`."""
    try:
        data = liquidity_context.load_liquidity_map()
    except Exception:
        data = None
    if not data:
        return []
    sym_ccys = liquidity_context.resolve_symbol_currencies(symbol)
    out: list[tuple[int, int, str]] = []
    for win in data.get("news_blackout_windows", []):
        raw_ccys = win.get("currencies")
        win_ccys = {str(c).strip().upper() for c in (raw_ccys or []) if str(c).strip()}
        single_ccy = str(win.get("currency", "")).strip().upper()
        if single_ccy:
            win_ccys.add(single_ccy)
        if win_ccys and ("ALL" not in win_ccys) and not (win_ccys & sym_ccys):
            continue
        try:
            st = int(pd.Timestamp(win["start_utc"]).tz_convert("UTC").timestamp() * 1000)
            en = int(pd.Timestamp(win["end_utc"]).tz_convert("UTC").timestamp() * 1000)
            out.append((st, en, str(win.get("title", "High-Impact News"))))
        except Exception:
            continue
    return sorted(out)


def _in_rollover(ts_utc: pd.Timestamp) -> bool:
    hr, mn = int(ts_utc.hour), int(ts_utc.minute)
    return hr >= DEAD_ROLLOVER_START_HOUR_UTC or (
        hr == DEAD_ROLLOVER_END_HOUR_UTC and mn < DEAD_ROLLOVER_END_MINUTE_UTC
    )


def _load_experimental_configs() -> list[ExperimentalFlowConfig]:
    return resolve_effective_flow_configs()


def _sync_mt5_frames(store: ParquetOHLCVStore, symbols: list[str], tfs: set[str]) -> None:
    try:
        from app.market_data import MT5MarketDataService

        svc = MT5MarketDataService(get_settings())
        for sym in symbols:
            for tf in sorted(tfs):
                try:
                    df = svc.fetch_rates_sync(sym, tf, count=600)
                    if df is not None and not df.empty:
                        store.merge_frame(tf, sym, df)
                except Exception:
                    continue
    except Exception as exc:
        print(f"[!] Không thể sync MT5 ({exc}), dùng dữ liệu Parquet cục bộ.")


def _select_target_live(
    side: str,
    entry: Decimal,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    trig_df: pd.DataFrame,
    *,
    setup_tf: str,
    macro_tf: str,
    trig_tf: str,
    swing_left: int,
    min_reward: Decimal,
    max_reward: Decimal,
) -> Decimal | None:
    """Bản sao chính xác 100% của `SMCAutoEngine._select_target` trong `app/smc_auto.py`."""
    setup_label = "9m" if setup_tf == "9min" else setup_tf
    macro_label = macro_tf.upper() if not macro_df.empty else "H1"
    candidates: list[tuple[pd.DataFrame, str]] = [(setup_df, setup_tf)]
    if setup_label != setup_tf:
        candidates.append((setup_df, setup_label))
    candidates.append((macro_df, macro_label))
    if macro_label != "H4":
        candidates.append((macro_df, "H4"))
    if not trig_df.empty:
        candidates.append((trig_df, trig_tf))

    kind = "high" if side == "buy" else "low"
    target_bias = "sell" if side == "buy" else "buy"
    fallback: Decimal | None = None

    for frame, tf_lbl in candidates:
        if frame is None or frame.empty:
            continue
        zones = [
            Zone(
                lower=sw.price,
                upper=sw.price,
                kind="pivot",
                bias=target_bias,  # type: ignore[arg-type]
                timeframe=tf_lbl,
                label=f"{tf_lbl} {kind} liquidity",
            )
            for sw in confirmed_swings(frame, left=swing_left, right=swing_left)
            if sw.kind == kind
        ]
        pools, _ = build_pools_for_frame(frame, zones, timeframe=tf_lbl)
        valid: list[Decimal] = []
        for pool in pools:
            lo_d, up_d = Decimal(str(pool.lower)), Decimal(str(pool.upper))
            if side == "buy":
                lvls = [lv for lv in (lo_d, up_d) if lv > entry]
                if lvls:
                    valid.append(min(lvls))
            else:
                lvls = [lv for lv in (lo_d, up_d) if lv < entry]
                if lvls:
                    valid.append(max(lvls))
        if not valid:
            continue
        nearest = min(valid, key=lambda v: abs(v - entry))
        if fallback is None:
            fallback = nearest
        qualifying = [t for t in valid if abs(t - entry) >= min_reward]
        qualifying_in_range = [t for t in qualifying if abs(t - entry) <= max_reward]
        if qualifying_in_range:
            return min(qualifying_in_range, key=lambda v: abs(v - entry))
        if qualifying:
            return min(qualifying, key=lambda v: abs(v - entry))
    return fallback


def _compute_live_sl_tp(
    symbol: str,
    flow_id: str,
    side: str,
    entry: float,
    zone: SMCZone,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    *,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    swing_left: int,
    buf_mult: float,
    primary_rr: float,
    min_opp_rr: float = MIN_OPPOSING_RR,
    max_opp_rr: float = MAX_OPPOSING_RR,
    cand_opp_tp: float | None = None,
    use_select_target: bool = False,
    adjust_tp_barriers: bool = False,
    buffer_cap_atr: float | None = None,
    sl_min_dist: float | None = None,
    sl_max_dist: float | None = None,
    max_sl_atr: float | None = None,
    max_sl_chase_atr: float | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    regime_atr_15m: float | None = None,
) -> tuple[float, float, float] | None:
    """Tính `(sl, tp, risk)` khớp từng dòng `_stop_price` & `_evaluate_candidate_order` / `_compute_sl_tp`."""
    if len(trig_df) < 14:
        return None
    cur_atr = float(atr(trig_df, period=14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None

    rp = get_risk_profile(symbol)
    entry_d = Decimal(str(entry))
    atr_d = Decimal(str(round(cur_atr, 6)))
    buffer_d = atr_d * Decimal(str(buf_mult))
    eff_buf_cap = buffer_cap_atr if buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buf = min(buffer_d, atr_d * Decimal(str(eff_buf_cap)))

    retest_win = min(len(trig_df), max(6, int(swing_left) * 3))
    recent = trig_df.tail(retest_win)
    is_sfp = str(zone.kind).lower() == "sfp_sweep"
    include_zone_edge = not is_sfp

    zone_w = float(zone.upper) - float(zone.lower)
    if include_zone_edge and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
        zone_anchor = Decimal(str(round(0.5 * (float(zone.lower) + float(zone.upper)), 6)))
    else:
        zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))
    zone_prot = zone_anchor - local_buf if side == "buy" else zone_anchor + local_buf

    if side == "buy":
        local_ext = Decimal(str(float(recent["low"].min())))
        stop_cand = local_ext - local_buf
        if include_zone_edge:
            stop_cand = min(stop_cand, zone_prot)
        raw_dist_f = float(entry_d - stop_cand)
    else:
        local_ext = Decimal(str(float(recent["high"].max())))
        stop_cand = local_ext + local_buf
        if include_zone_edge:
            stop_cand = max(stop_cand, zone_prot)
        raw_dist_f = float(stop_cand - entry_d)

    chase_sl_cap = (
        float(max_sl_chase_atr)
        if max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist_f > chase_sl_cap * cur_atr:
        return None

    tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
    max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
    tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
    eff_max_sl_atr = max_sl_atr if max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    atr_sl_cap = atr_d * Decimal(str(eff_max_sl_atr))

    dyn_b = resolve_dynamic_sl_tp_bounds(
        symbol,
        sl_min_override=sl_min_dist,
        sl_max_override=sl_max_dist,
        tp_floor_override=tp_floor_override,
        tp_ceiling_override=tp_ceiling_override,
        max_tf_scale=max_tf_scale_f,
        tp_tf_scale=tp_tf_scale_f,
        regime_atr_15m=regime_atr_15m,
        current_price=float(entry),
    )
    if dyn_b["sl_min_override"] is not None:
        min_dist = max(
            Decimal(str(round(dyn_b["sl_min_override"], 6))),
            atr_d * Decimal(str(rp.atr_floor_mult)),
        )
    else:
        min_dist = max(
            Decimal(str(round(dyn_b["abs_min_dist"], 6))),
            min(Decimal(str(round(dyn_b["min_dist"], 6))), atr_d * Decimal(str(rp.atr_floor_mult))),
        )
    max_dist = Decimal(str(round(dyn_b["sl_max_dist"], 6)))

    try:
        bar_open_hr = int(pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True).hour)
        if US_SESSION_HOURS_UTC[0] <= bar_open_hr <= US_SESSION_HOURS_UTC[1]:
            max_dist = max_dist * US_SESSION_MAX_SL_MULT
            min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_d * Decimal("0.95")))
    except Exception:
        pass
    max_dist = max(min_dist, min(max_dist, atr_sl_cap))

    if side == "buy":
        if stop_cand >= entry_d:
            stop_cand = entry_d - min_dist
        dist_d = entry_d - stop_cand
        if dist_d < min_dist:
            stop_cand = entry_d - min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d - max_dist
    else:
        if stop_cand <= entry_d:
            stop_cand = entry_d + min_dist
        dist_d = stop_cand - entry_d
        if dist_d < min_dist:
            stop_cand = entry_d + min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d + max_dist

    stop_cand = _snap_dec(symbol, stop_cand)
    risk_d = abs(entry_d - stop_cand)
    if risk_d <= 0:
        return None

    min_rew = risk_d * Decimal(str(min_opp_rr))
    max_rew = min(risk_d * Decimal(str(max_opp_rr)), max(min_rew, atr_d * Decimal("2.5")))
    default_rew = risk_d * Decimal(str(primary_rr))

    if use_select_target:
        target_d = _select_target_live(
            side,
            entry_d,
            setup_df,
            macro_df,
            trig_df,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            trig_tf=trig_tf,
            swing_left=swing_left,
            min_reward=min_rew,
            max_reward=max_rew,
        )
        opp_d = Decimal(str(round(cand_opp_tp, 5))) if (cand_opp_tp is not None and cand_opp_tp > 0) else None
        if opp_d is not None and abs(opp_d - entry_d) >= min_rew:
            opp_rew = abs(opp_d - entry_d)
            if opp_rew > max_rew:
                target_d = entry_d + max_rew if side == "buy" else entry_d - max_rew
            else:
                target_d = opp_d
        elif target_d is None:
            target_d = entry_d + default_rew if side == "buy" else entry_d - default_rew
        else:
            rew = abs(target_d - entry_d)
            if rew > max_rew:
                target_d = entry_d + max_rew if side == "buy" else entry_d - max_rew
            elif rew < min_rew:
                target_d = entry_d + min_rew if side == "buy" else entry_d - min_rew
    else:
        target_d = entry_d + default_rew if side == "buy" else entry_d - default_rew

    tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
    tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
    rew_final = abs(target_d - entry_d)
    if rew_final > tp_ceiling:
        target_d = entry_d + tp_ceiling if side == "buy" else entry_d - tp_ceiling
    elif rew_final < tp_floor:
        target_d = entry_d + tp_floor if side == "buy" else entry_d - tp_floor

    if adjust_tp_barriers:
        try:
            pit_at = _infer_frame_close_utc(trig_df, trig_tf)
            pit_pools = _get_pit_external_pools(symbol, pit_at, setup_df) if pit_at is not None else None
            target_d = liquidity_context.adjust_tp_for_htf_barriers(
                symbol,
                side,
                entry_d,
                target_d,
                cur_atr,
                min_reward=risk_d * Decimal("1.2"),
                htf_frame=setup_df,
                external_pools=pit_pools,
            )
        except Exception:
            pass

    target_d = _snap_dec(symbol, target_d)
    return float(stop_cand), float(target_d), float(risk_d)


def _first_true_offset(mask: np.ndarray) -> int | None:
    if mask.size == 0 or not mask.any():
        return None
    return int(np.argmax(mask))


def _sim_forward_live_parity(
    symbol: str,
    stream: SymbolPriceStream,
    fill_msc: int,
    side: str,
    entry: float,
    sl: float,
    tp: float,
    risk: float,
    volume: Decimal,
    *,
    momentum_df: pd.DataFrame,
    momentum_close_msc: np.ndarray,
    opposing_walls: list[float],
    news_windows_msc: list[tuple[int, int, str]],
) -> dict[str, Any]:
    """Mô phỏng vòng đời lệnh khớp 1:1 `live_trading.py` trên luồng Tick / Sub-bar."""
    t_msc, bids, asks, is_tick = stream.slice_after(fill_msc)
    rp = get_risk_profile(symbol)
    spec = _symbol_spec(symbol)
    entry_d = _snap_dec(symbol, Decimal(str(entry)))
    init_risk_d = Decimal(str(risk))
    be_offset_d = Decimal(str(rp.be_offset))

    active_sl = float(sl)
    active_tp = float(tp)
    cur_vol = volume
    init_vol = volume
    realized_r_weighted = 0.0
    be_done = False
    ext_count = 0
    partial_done = False
    defensive_locked = False
    last_ext_try_msc = 0
    events_log: list[str] = []
    event_kinds: list[str] = [EVENT_ENTRY]

    if len(t_msc) == 0:
        ts_now = pd.Timestamp(fill_msc, unit="ms", tz="UTC")
        return {
            "outcome": "OPEN",
            "r_mult": 0.0,
            "exit_utc": ts_now,
            "exit_px": entry,
            "final_sl": active_sl,
            "final_tp": active_tp,
            "lifecycle_note": "no_ticks_after_entry",
            "lifecycle_events": [EVENT_ENTRY, EVENT_OPEN],
            "tick_exact": is_tick,
        }

    exit_arr = bids if side == "buy" else asks
    is_buy = side == "buy"
    n_pts = len(t_msc)
    cur_idx = 0
    cached_levels: tuple[float, float] | None = None
    sl_idx_abs: int | None = None
    tp_idx_abs: int | None = None
    be_idx_abs: int | None = None
    cached_mom: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())

    while cur_idx < n_pts:
        lvl_key = (active_sl, active_tp)
        if cached_levels != lvl_key:
            cached_levels = lvl_key
            rem_full = exit_arr[cur_idx:]
            sl_rel = _first_true_offset(rem_full <= active_sl if is_buy else rem_full >= active_sl)
            sl_idx_abs = (cur_idx + sl_rel) if sl_rel is not None else None
            # Không cần quét TP xa hơn điểm chạm SL
            tp_end = (sl_idx_abs + 1) if sl_idx_abs is not None else n_pts
            rem_tp = exit_arr[cur_idx:tp_end]
            tp_rel = _first_true_offset(rem_tp >= active_tp if is_buy else rem_tp <= active_tp)
            tp_idx_abs = (cur_idx + tp_rel) if tp_rel is not None else None

            be_idx_abs = None
            sl_prot = (active_sl < entry) if is_buy else (active_sl > entry)
            if sl_prot:
                cur_risk = (entry - active_sl) if is_buy else (active_sl - entry)
                if cur_risk > 0:
                    be_trig_px = (entry + float(BE_TRIGGER_RR) * cur_risk) if is_buy else (entry - float(BE_TRIGGER_RR) * cur_risk)
                    be_end = min(x for x in (sl_idx_abs, tp_idx_abs, n_pts) if x is not None)
                    rem_be = exit_arr[cur_idx:be_end]
                    be_rel = _first_true_offset(rem_be >= be_trig_px if is_buy else rem_be <= be_trig_px)
                    be_idx_abs = (cur_idx + be_rel) if be_rel is not None else None

        bound_idx = min(x for x in (sl_idx_abs, tp_idx_abs, n_pts) if x is not None)
        sl_off = (sl_idx_abs - cur_idx) if sl_idx_abs is not None else None
        tp_off = (tp_idx_abs - cur_idx) if tp_idx_abs is not None else None
        be_off = (be_idx_abs - cur_idx) if (be_idx_abs is not None and be_idx_abs >= cur_idx) else None
        sl_protective = (active_sl < entry) if is_buy else (active_sl > entry)

        rem_px = exit_arr[cur_idx:bound_idx]
        rem_t = t_msc[cur_idx:bound_idx]

        # 3. Tìm điểm kích hoạt Pre-News Shield (+0.35R trong cửa sổ tin đỏ, giới hạn trước SL/TP)
        news_off: int | None = None
        news_title_hit = ""
        if sl_protective and news_windows_msc and len(rem_t) > 0:
            be_cand_px = float(_snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d))
            sh_trig_px = (entry + 0.35 * risk) if is_buy else (entry - 0.35 * risk)
            t_cur_val = int(rem_t[0])
            t_end_val = int(rem_t[-1])
            for win in news_windows_msc:
                w_st, w_en, w_title = int(win[0]), int(win[1]), str(win[2])
                w_known = int(win[3]) if len(win) >= 4 else 0
                eff_st = max(w_st, t_cur_val, w_known)
                if w_en < eff_st:
                    continue
                if w_st > t_end_val:
                    break
                i0 = int(np.searchsorted(rem_t, eff_st, side="left"))
                i1 = int(np.searchsorted(rem_t, w_en, side="right"))
                if i0 >= i1:
                    continue
                seg = rem_px[i0:i1]
                cond = (seg >= sh_trig_px) & (seg > be_cand_px) if is_buy else (seg <= sh_trig_px) & (seg < be_cand_px)
                sub_off = _first_true_offset(cond)
                if sub_off is not None:
                    cand_off = i0 + sub_off
                    if news_off is None or cand_off < news_off:
                        news_off = cand_off
                        news_title_hit = w_title
                    break

        # 4. Tìm điểm chạm vùng >= 85% TP (Near-TP: Momentum Extension / Partial TP / Defensive Lock, giới hạn trước SL/TP)
        near_off: int | None = None
        tp_span = (active_tp - entry) if is_buy else (entry - active_tp)
        if tp_span > 0 and ext_count < MAX_TP_EXTENSIONS and len(rem_px) > 0:
            near_px = (entry + float(NEAR_TP_TRIGGER_FRACTION) * tp_span) if is_buy else (entry - float(NEAR_TP_TRIGGER_FRACTION) * tp_span)
            min_try_msc = last_ext_try_msc + 10_000
            start_near = int(np.searchsorted(rem_t, min_try_msc, side="left")) if last_ext_try_msc > 0 else 0
            if start_near < len(rem_px):
                seg_n = rem_px[start_near:]
                cond_n = (seg_n >= near_px) & (seg_n < active_tp) if is_buy else (seg_n <= near_px) & (seg_n > active_tp)
                sub_n = _first_true_offset(cond_n)
                if sub_n is not None:
                    near_off = start_near + sub_n

        # Chọn sự kiện xảy ra SỚM NHẤT theo thời gian thực; tại cùng 1 tick ưu tiên khớp SL -> TP -> BE -> News -> NearTP
        candidates: list[tuple[int, int, str]] = []
        if sl_off is not None:
            candidates.append((sl_off, 0, "SL"))
        if tp_off is not None:
            candidates.append((tp_off, 1, "TP"))
        if be_off is not None:
            candidates.append((be_off, 2, "BE"))
        if news_off is not None:
            candidates.append((news_off, 3, "NEWS"))
        if near_off is not None:
            candidates.append((near_off, 4, "NEAR_TP"))

        if not candidates:
            break

        ev_off, _, ev_kind = min(candidates, key=lambda x: (x[0], x[1]))
        ev_idx = cur_idx + ev_off
        ev_msc = int(t_msc[ev_idx])
        ev_px = float(exit_arr[ev_idx])

        if ev_kind == "SL":
            fill_exit = active_sl
            leg_r = ((fill_exit - entry) / risk) if is_buy else ((entry - fill_exit) / risk)
            rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
            total_r = realized_r_weighted + rem_frac * leg_r
            if partial_done or ext_count > 0 or defensive_locked:
                out_lbl = "TRAIL" if total_r > 0 else "SL"
            elif be_done:
                out_lbl = "BE"
            else:
                out_lbl = "SL"
            return {
                "outcome": out_lbl,
                "r_mult": round(total_r, 3),
                "exit_utc": pd.Timestamp(ev_msc, unit="ms", tz="UTC"),
                "exit_px": fill_exit,
                "final_sl": active_sl,
                "final_tp": active_tp,
                "lifecycle_note": " -> ".join(events_log) if events_log else "direct_sl",
                "lifecycle_events": [*event_kinds, EVENT_EXIT_SL],
                "tick_exact": is_tick,
            }

        if ev_kind == "TP":
            fill_exit = active_tp
            leg_r = ((fill_exit - entry) / risk) if is_buy else ((entry - fill_exit) / risk)
            rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
            total_r = realized_r_weighted + rem_frac * leg_r
            events_log.append(f"TP@{fill_exit:g}")
            return {
                "outcome": "TP",
                "r_mult": round(total_r, 3),
                "exit_utc": pd.Timestamp(ev_msc, unit="ms", tz="UTC"),
                "exit_px": fill_exit,
                "final_sl": active_sl,
                "final_tp": active_tp,
                "lifecycle_note": " -> ".join(events_log),
                "lifecycle_events": [*event_kinds, EVENT_EXIT_TP],
                "tick_exact": is_tick,
            }

        if ev_kind == "BE":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            active_sl = float(new_sl_d)
            be_done = True
            events_log.append(f"BE1.2R(sl={active_sl:g})")
            event_kinds.append(EVENT_BE_ARMED)
            # Kiểm tra từ tick kế tiếp (ev_idx + 1) giống MT5 xử lý modify lệnh sau tick hiện tại
            cur_idx = ev_idx + 1
            continue

        if ev_kind == "NEWS":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            active_sl = float(new_sl_d)
            be_done = True
            events_log.append(f"PreNewsBE[{news_title_hit[:18]}](sl={active_sl:g})")
            event_kinds.append(EVENT_PRE_NEWS_BE)
            cur_idx = ev_idx + 1
            continue

        if ev_kind == "NEAR_TP":
            last_ext_try_msc = ev_msc
            # Lấy các nến momentum_df đã đóng trước hoặc tại ev_msc (cache theo m_end)
            m_end = int(bisect.bisect_right(momentum_close_msc, ev_msc))
            if cached_mom[0] != m_end:
                cached_mom = (m_end, momentum_df.iloc[max(0, m_end - 60) : m_end] if m_end >= 14 else pd.DataFrame())
            f_mom = cached_mom[1]
            cur_px_d = Decimal(str(round(ev_px, 6)))
            cur_sl_d = Decimal(str(round(active_sl, 6)))
            cur_tp_d = Decimal(str(round(active_tp, 6)))

            decision = decide_near_tp_action(
                side=side,
                entry=entry_d,
                current_sl=cur_sl_d,
                current_tp=cur_tp_d,
                current_price=cur_px_d,
                frame_15m=f_mom,
                extension_count=ext_count,
                initial_risk=init_risk_d,
                opposing_levels=opposing_walls,
                partial_done=partial_done,
                defensive_locked=defensive_locked,
                current_volume=cur_vol,
                volume_spec_provider=lambda: (spec.volume_min, spec.volume_step),
            )
            if decision.action == ACTION_EXTEND:
                if decision.wants_partial:
                    partial_done = True
                    part_vol = decision.partial_volume
                    part_r = ((ev_px - entry) / risk) if is_buy else ((entry - ev_px) / risk)
                    realized_r_weighted += float(part_vol / init_vol) * part_r
                    cur_vol = decision.remaining_volume
                    events_log.append(f"Part50%@{ev_px:g}")
                    event_kinds.append(EVENT_PARTIAL_CLOSE)
                ext_sl, ext_tp, _ = decision.extension_levels(decision.wants_partial)
                active_sl = float(_snap_dec(symbol, ext_sl))
                active_tp = float(_snap_dec(symbol, ext_tp))
                ext_count += 1
                be_done = True
                events_log.append(f"Ext{ext_count}(sl={active_sl:g},tp={active_tp:g})")
                event_kinds.append(EVENT_TP_EXTEND)
            elif decision.action == ACTION_DEFENSIVE_LOCK and decision.new_sl is not None:
                active_sl = float(_snap_dec(symbol, decision.new_sl))
                defensive_locked = True
                be_done = True
                events_log.append(f"DefLock38%(sl={active_sl:g})")
                event_kinds.append(EVENT_DEFENSIVE_LOCK)

            cur_idx = ev_idx + 1
            continue

    last_px = float(exit_arr[-1])
    leg_r_open = ((last_px - entry) / risk) if is_buy else ((entry - last_px) / risk)
    rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
    total_open_r = realized_r_weighted + rem_frac * leg_r_open
    return {
        "outcome": "OPEN",
        "r_mult": round(total_open_r, 3),
        "exit_utc": pd.Timestamp(int(t_msc[-1]), unit="ms", tz="UTC"),
        "exit_px": last_px,
        "final_sl": active_sl,
        "final_tp": active_tp,
        "lifecycle_note": " -> ".join(events_log) if events_log else "holding",
        "lifecycle_events": [*event_kinds, EVENT_OPEN],
        "tick_exact": is_tick,
    }


def _infer_frame_close_utc(df: pd.DataFrame | None, tf: str | None = None) -> pd.Timestamp | None:
    if df is None or df.empty or "datetime" not in df.columns:
        return None
    try:
        dt_last = pd.to_datetime(df["datetime"].iloc[-1], utc=True)
        if tf and tf in TIMEFRAMES:
            return dt_last + TIMEFRAMES[tf]
        if len(df) >= 2:
            dt_prev = pd.to_datetime(df["datetime"].iloc[-2], utc=True)
            step = dt_last - dt_prev
            if step > pd.Timedelta(0):
                return dt_last + step
        return dt_last + pd.Timedelta(hours=1)
    except Exception:
        return None


def _opposing_macro_walls(
    symbol: str,
    side: str,
    htf_frame: pd.DataFrame,
    at_utc: pd.Timestamp | None = None,
) -> list[float]:
    try:
        opp_side = "sell" if side == "buy" else "buy"
        eff_at = at_utc if at_utc is not None else _infer_frame_close_utc(htf_frame)
        pools = (
            _get_pit_external_pools(symbol, eff_at, htf_frame)
            if eff_at is not None
            else liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
        )
        return [
            float(p.price)
            for p in pools
            if getattr(p, "side", None) == opp_side
            and str(getattr(p, "kind", "")).lower() in liquidity_context.MACRO_WALL_KINDS
        ]
    except Exception:
        return []


_MAP_ARCHIVE_CACHE: dict[Any, Any] = {}
_AVOID_ARCHIVE_CACHE: dict[Any, Any] = {}
_ORIG_BT_GET_EXT_POOLS = liquidity_context.get_external_liquidity_pools
_ORIG_BT_GET_EFF_MIN_SCORE = liquidity_context.get_effective_min_pool_score


def _resolve_bt_archive_dir() -> Path | None:
    cache_path = getattr(liquidity_context, "_CACHE_PATH", None)
    default_path = getattr(liquidity_context, "DEFAULT_MAP_PATH", None)
    if default_path is None:
        return None
    if cache_path is not None and Path(cache_path).resolve() != Path(default_path).resolve():
        return None
    return Path(default_path).resolve().parent / "map_plan_history"


def _get_pit_external_pools(
    symbol: str,
    at_utc: pd.Timestamp,
    htf_frame: pd.DataFrame,
) -> list:
    if liquidity_context.get_external_liquidity_pools is not _ORIG_BT_GET_EXT_POOLS:
        return liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _MAP_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanArchiveIndex

                _MAP_ARCHIVE_CACHE[cache_k] = MapPlanArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _MAP_ARCHIVE_CACHE[cache_k] = None
        idx = _MAP_ARCHIVE_CACHE.get(cache_k)
        if idx is not None and idx.snapshot_count > 0:
            pit_pools = idx.get_pools_at(at_utc, htf_frame=htf_frame)
            if pit_pools is not None:
                return pit_pools
    return liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)


def _get_pit_effective_min_pool_score(
    symbol: str,
    price: float | None,
    at_utc: pd.Timestamp,
) -> tuple[float, str | None]:
    if liquidity_context.get_effective_min_pool_score is not _ORIG_BT_GET_EFF_MIN_SCORE:
        return liquidity_context.get_effective_min_pool_score(symbol, price, at_utc)
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _AVOID_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanAvoidZoneArchiveIndex

                _AVOID_ARCHIVE_CACHE[cache_k] = MapPlanAvoidZoneArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _AVOID_ARCHIVE_CACHE[cache_k] = None
        idx = _AVOID_ARCHIVE_CACHE.get(cache_k)
        if idx is not None and idx.snapshot_count > 0:
            hit_snap, az_sc, az_note = idx.lookup_at(price, at_utc)
            if hit_snap:
                from app.configs import get_plan_profile

                plan_prof = get_plan_profile(symbol)
                req = float(plan_prof.base_min_pool_score)
                reasons: list[str] = []
                ref = pd.to_datetime(at_utc, utc=True)
                if plan_prof.weekend_min_pool_score > req and ref.weekday() >= 5:
                    req = float(plan_prof.weekend_min_pool_score)
                    reasons.append("weekend_thin_book")
                if az_sc is not None and az_note is not None:
                    if az_sc > req:
                        req = az_sc
                    reasons.append(az_note)
                return req, (", ".join(reasons) if reasons else None)
    return liquidity_context.get_effective_min_pool_score(symbol, price, at_utc)


def _merge_archived_news_windows(
    symbol: str,
    current_wins: list[tuple[int, int, str]],
) -> list[tuple[Any, ...]]:
    try:
        from app.map_plan_archive import load_archived_news_windows_pit_msc

        archived = load_archived_news_windows_pit_msc(symbol)
    except Exception:
        archived = []
    cur_known = 0
    try:
        mdata = liquidity_context.load_liquidity_map() or {}
        raw_gen = mdata.get("updated_at") or mdata.get("generated_at")
        if raw_gen:
            gts = pd.to_datetime(raw_gen, utc=True, errors="coerce")
            if not pd.isna(gts):
                cur_known = int(gts.timestamp() * 1000)
    except Exception:
        cur_known = 0
    by_span: dict[tuple[int, int], tuple[int, str]] = {}
    for st, en, title, known in archived:
        by_span[(int(st), int(en))] = (int(known), str(title))
    for win in current_wins:
        st, en, title = int(win[0]), int(win[1]), str(win[2])
        known = int(win[3]) if len(win) >= 4 else cur_known
        prev = by_span.get((st, en))
        if prev is None or known < prev[0]:
            by_span[(st, en)] = (known, title)
    merged = [(st, en, title, known) for (st, en), (known, title) in by_span.items()]
    merged.sort(key=lambda x: x[0])
    return merged


def _check_pit_news_blackout(
    symbol: str,
    ts_utc: pd.Timestamp,
    news_windows_msc: list[tuple[Any, ...]],
) -> bool:
    ts_msc = int(ts_utc.timestamp() * 1000)
    for win in news_windows_msc:
        w_st, w_en = int(win[0]), int(win[1])
        w_known = int(win[3]) if len(win) >= 4 else 0
        if w_known <= ts_msc and w_st <= ts_msc <= w_en:
            return True
    if not news_windows_msc and liquidity_context.check_news_blackout(symbol, ts_utc):
        return True
    return False


def _prep_f15_momentum(
    frames: dict[str, pd.DataFrame],
    t_df: pd.DataFrame,
    t_dt: pd.Timedelta,
    t_cls_msc: np.ndarray,
) -> tuple[pd.DataFrame, np.ndarray]:
    if t_df is not None and not t_df.empty and len(t_df) >= 14:
        return t_df, t_cls_msc
    f15 = frames.get("15min", pd.DataFrame())
    if f15 is None or f15.empty:
        return t_df, t_cls_msc
    f15_sorted = f15.sort_values("datetime").reset_index(drop=True)
    f15_dt = TIMEFRAMES["15min"]
    f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    return f15_sorted, f15_msc


def _build_f15_atr_lookup(frames: dict[str, pd.DataFrame]) -> tuple[np.ndarray, np.ndarray]:
    """Chuẩn bị mảng đóng cửa & `ATR_15m` để tra cứu nhân quả `Rolling Median ATR_15m` (`2,400` nến = 25 ngày)."""
    f15 = frames.get("15min", pd.DataFrame())
    if f15 is None or len(f15) < 20:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    f15_sorted = f15.sort_values("datetime").reset_index(drop=True)
    f15_msc = (
        (pd.to_datetime(f15_sorted["datetime"], utc=True) + TIMEFRAMES["15min"]).astype("int64") // 1_000_000
    ).to_numpy(dtype=np.int64)
    atr15 = atr(f15_sorted, period=14).to_numpy(dtype=np.float64)
    return f15_msc, atr15


def _lookup_causal_regime_atr15(
    bar_close: pd.Timestamp,
    f15_atr_msc: np.ndarray,
    f15_atr_arr: np.ndarray,
    symbol: str,
    entry_price: float,
) -> float | None:
    """Tra cứu nhân quả `Rolling Median ATR_15m` của các nến `15m` đã đóng trước/tại `bar_close` (0 lookahead)."""
    if len(f15_atr_msc) >= 64:
        bc_msc = int(bar_close.timestamp() * 1000)
        k = int(bisect.bisect_right(f15_atr_msc, bc_msc))
        if k >= 64:
            slc = f15_atr_arr[max(0, k - REGIME_ATR_WINDOW_BARS_15M) : k]
            fin = slc[np.isfinite(slc) & (slc > 0)]
            if len(fin) >= 48:
                return float(np.median(fin))
    return liquidity_context.get_symbol_regime_atr_15m(symbol, current_price=entry_price)


def backtest_l1_v2_flow(
    symbol: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    ob_only: bool,
    composite_poi: bool = False,
    swing_left: int,
    disp_mult: float,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_chase: float = L1_MAX_CHASE_ATR,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    max_macro_e21_counter_atr: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    """Mô phỏng Luồng 1 V2 (`L1 / X1 / B1 / J1`) khớp 100% stateful `3-Zone Institutional POI Stack` của `SMCAutoEngine`."""
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    allowed_kinds = allowed_l1_zone_kinds(ob_only=ob_only, composite_poi=composite_poi)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_times = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_times + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_arr = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    warmup_cut = start_utc - pd.Timedelta(days=5)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))

    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    active_stack: list[dict[str, Any]] = []
    cached_macro: tuple[int, str | None] = (-1, None)
    cached_setup_key: tuple[int, str | None] = (-1, None)
    cached_obs: list[SMCZone] = []
    cached_s_sub: pd.DataFrame = pd.DataFrame()
    cached_setup_struct: str | None = None

    for i in range(i0, len(t_df)):
        bar_open = t_times.iloc[i]
        bar_close = t_cls.iloc[i]
        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_macro[0] != idx_m:
            m_sub_bias = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_macro = (idx_m, determine_structure_bias(m_sub_bias, left=swing_left))
        bias = cached_macro[1]
        if bias is None:
            active_stack.clear()
            continue

        if cached_setup_key != (idx_s, bias):
            cached_setup_key = (idx_s, bias)
            cached_s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            cached_setup_struct = determine_structure_bias(cached_s_sub.tail(60).reset_index(drop=True), left=swing_left)
            s_zone_win = cached_s_sub.tail(80).reset_index(drop=True)
            local_bias = determine_structure_bias(s_zone_win, left=swing_left)
            is_counter_local = bool(local_bias is not None and local_bias != bias)
            cached_obs = find_order_blocks(s_zone_win, bias, left=swing_left)
            s_last_row = s_zone_win.iloc[-1]
            s_last_time = pd.Timestamp(s_last_row["datetime"])
            l_last_s, h_last_s = float(s_last_row["low"]), float(s_last_row["high"])

            eps = [
                ep for ep in find_institutional_pois(
                    s_zone_win,
                    bias,
                    left=swing_left,
                    strong_ob_only=True,
                    max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                    reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                    is_counter_local=is_counter_local,
                    discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    composite_poi=composite_poi,
                )
                if pd.Timestamp(ep.zone.formed_at) < s_last_time
                and (allowed_kinds is None or ep.zone.kind in allowed_kinds)
            ]
            eps_sorted = sorted(eps, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
            picked = eps_sorted[:L1_POI_STACK_SIZE]
            if len(eps_sorted) > L1_POI_STACK_SIZE:
                ext_ep = min(eps_sorted, key=lambda ep: ep.zone.lower if bias == "buy" else -ep.zone.upper)
                if ext_ep not in picked:
                    picked[-1] = ext_ep

            existing_map = {(it["zone"].kind, pd.Timestamp(it["zone"].formed_at)): it for it in active_stack}
            new_stack: list[dict[str, Any]] = []
            seen_keys: set[tuple[str, pd.Timestamp]] = set()
            for it in active_stack:
                if it["stage"] == "retest" and it["zone"].side == bias:
                    if is_counter_local and (
                        (bias == "buy" and it["dr_pos"] > L1_DISCOUNT_PULLBACK_CAP)
                        or (bias == "sell" and it["dr_pos"] < (1.0 - L1_DISCOUNT_PULLBACK_CAP))
                    ):
                        continue
                    k_it = (it["zone"].kind, pd.Timestamp(it["zone"].formed_at))
                    new_stack.append(it)
                    seen_keys.add(k_it)
            for ep in picked:
                k_ep = (ep.zone.kind, pd.Timestamp(ep.zone.formed_at))
                if k_ep in seen_keys:
                    continue
                if k_ep in existing_map:
                    cur_it = existing_map[k_ep]
                    cur_it["has_ob_fvg_overlap"] = ep.has_ob_fvg_overlap
                    cur_it["dr_pos"] = ep.dr_pos
                    new_stack.append(cur_it)
                else:
                    touch_now = l_last_s <= ep.zone.upper and h_last_s >= ep.zone.lower
                    new_stack.append({
                        "zone": ep.zone,
                        "stage": "retest" if touch_now else "candidate",
                        "retest_at": s_last_time if touch_now else None,
                        "has_ob_fvg_overlap": ep.has_ob_fvg_overlap,
                        "dr_pos": ep.dr_pos,
                    })
                seen_keys.add(k_ep)
                if len(new_stack) >= L1_POI_STACK_SIZE:
                    break
            active_stack = new_stack[:L1_POI_STACK_SIZE]
        s_sub = cached_s_sub

        # Cập nhật _maybe_promote_3m_retest & runaway trên từng cây nến Trigger
        row_t = t_df.iloc[i]
        o_t, h_t, l_t, c_t = float(row_t["open"]), float(row_t["high"]), float(row_t["low"]), float(row_t["close"])
        cur_atr = float(t_atr_arr[i])
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr if (math.isfinite(cur_atr) and cur_atr > 0) else 0.0
        surviving: list[dict[str, Any]] = []
        for it in active_stack:
            z = it["zone"]
            if bar_open > pd.Timestamp(z.formed_at):
                if (z.side == "buy" and c_t < z.lower - tol_inv) or (z.side == "sell" and c_t > z.upper + tol_inv):
                    continue
                if (
                    it["stage"] == "retest"
                    and it["retest_at"] is not None
                    and bar_close > it["retest_at"]
                    and math.isfinite(cur_atr)
                    and cur_atr > 0
                ):
                    run_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
                    if run_atr > L1_EXPIRE_RUNAWAY_ATR:
                        continue
                if it["stage"] == "candidate" and l_t <= z.upper and h_t >= z.lower:
                    it["stage"] = "retest"
                    it["retest_at"] = bar_open
            surviving.append(it)
        active_stack = surviving

        if bar_close < start_utc:
            continue
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not math.isfinite(cur_atr) or cur_atr <= 0 or not active_stack:
            continue
        if _check_pit_news_blackout(symbol, bar_close, news_windows_msc) or _in_rollover(bar_close):
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if align_setup and cached_setup_struct != bias:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_arr[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_arr[idx_m - 1])
                m_e = float(m_e21_arr[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue

        retested_setups = []
        for it in active_stack:
            z = it["zone"]
            if allowed_kinds is not None and z.kind not in allowed_kinds:
                continue
            if not (
                it["stage"] == "retest"
                and z.side == bias
                and it["retest_at"] is not None
                and bar_close > it["retest_at"]
                and not ((z.side == "buy" and c_t < z.lower) or (z.side == "sell" and c_t > z.upper))
            ):
                continue
            chase_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
            if chase_atr > max_chase:
                continue
            retested_setups.append(it)

        if not retested_setups:
            continue
        retested_setups.sort(key=lambda s: (not s["has_ob_fvg_overlap"], s["dr_pos"] if bias == "buy" else -s["dr_pos"]))
        chosen_it = retested_setups[0]
        z_sel: SMCZone = chosen_it["zone"]

        body_atr = abs(c_t - o_t) / cur_atr
        dir_candle_ok = (c_t > o_t) if z_sel.side == "buy" else (c_t < o_t)
        if not L1_ALLOW_SFP_WITHOUT_MSS and (not dir_candle_ok or body_atr < disp_mult or body_atr > max_mss_body):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        has_mss = has_mss_displacement(t_sub, z_sel.side, displacement_atr=disp_mult, swing_window=swing_left)
        mss_ok = has_mss and (body_atr <= max_mss_body)

        has_sfp = False
        if L1_ALLOW_SFP_WITHOUT_MSS and not mss_ok:
            sfp_res = check_sfp_sweep_trigger(
                t_sub, swing_left=swing_left, max_penetration_atr=LIVE_SFP_TRIGGER[0], min_wick_body_ratio=LIVE_SFP_TRIGGER[1]
            )
            sfp_dir = (c_t >= o_t) if z_sel.side == "buy" else (c_t <= o_t)
            sfp_near = (l_t <= z_sel.upper + L1_SFP_NEAR_POI_ATR * cur_atr) if z_sel.side == "buy" else (h_t >= z_sel.lower - L1_SFP_NEAR_POI_ATR * cur_atr)
            has_sfp = bool(sfp_res.is_sweep and sfp_res.side == z_sel.side and sfp_dir and sfp_near)

        if not (mss_ok or has_sfp):
            continue

        entry, fill_msc, _ = stream.resolve_entry(z_sel.side, bar_close, c_t)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, "L1", z_sel.side, entry, z_sel, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=True, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        pit_walls_l1 = _get_pit_external_pools(symbol, bar_close, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, z_sel.side, Decimal(str(entry)), Decimal(str(risk)), min_room_rr=Decimal("0.6"), htf_frame=s_sub, external_pools=pit_walls_l1
        ):
            continue

        trap_code, trap_reason = check_smart_antitrap_shield(
            symbol, z_sel.side, "L1", t_sub,
            confirm_time=bar_close, has_mss=bool(has_mss), active_zone=z_sel,
            setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left, intact_obs=cached_obs,
        )
        if trap_code and trap_reason:
            continue

        vol = _estimate_position_volume(symbol, z_sel.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, z_sel.side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z_sel.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        # Sau khi khớp lệnh thành công, Live tiêu thụ setup đó khỏi stack
        active_stack = [it for it in active_stack if it is not chosen_it]
        trades.append(
            SimTrade(
                symbol=symbol, flow_id="L1", entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z_sel.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z_sel.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_experimental_poi_flow(
    symbol: str,
    flow_id: str,
    poi_kind: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    disp_mult: float = 0.50,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    max_chase: float = L1_MAX_CHASE_ATR,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    zone_ttl_bars: int = 48,
    retest_win: int = 12,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    """Mô phỏng L4/L5/L7 khớp `app/experimental_flows.py`."""
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_poi = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_poi = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_poi = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s_zones: tuple[int, str | None, str | None, list[SMCZone]] = (-1, None, None, [])

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if _in_rollover(bar_close):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bar_close, news_windows_msc):
            continue

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_m = (idx_m, determine_structure_bias(m_sub_b, left=swing_left))
        bias = cached_m[1]
        if bias is None:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_poi[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_poi[idx_m - 1])
                m_e = float(m_e21_poi[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        if cached_s_zones[0] != idx_s or cached_s_zones[1] != bias:
            s_bias = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=swing_left) if align_setup else bias
            z_list = detect_poi_zones_by_kind(s_sub, bias, poi_kind, left=swing_left) if (not align_setup or s_bias == bias) else []
            cached_s_zones = (idx_s, bias, s_bias, z_list)
        if align_setup and cached_s_zones[2] != bias:
            continue
        zones = cached_s_zones[3]
        if not zones:
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row_i = t_df.iloc[i]
        last_o, last_c = float(row_i["open"]), float(row_i["close"])
        body_atr_i = abs(last_c - last_o) / cur_atr
        dir_ok_i = (last_c > last_o) if bias == "buy" else (last_c < last_o)
        if not dir_ok_i or body_atr_i < disp_mult or body_atr_i > max_mss_body:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        zone_ttl = s_dt * zone_ttl_bars
        valid = [
            z for z in zones
            if (pd.Timestamp(z.formed_at) + s_dt) <= bar_close
            and (bar_close - (pd.Timestamp(z.formed_at) + s_dt)) <= zone_ttl
        ]
        if not valid:
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_ts = pd.to_datetime(s_sub["datetime"], utc=True)
        s_cl = s_sub["close"].to_numpy(float)
        t_ts = pd.to_datetime(t_sub["datetime"], utc=True)
        t_cl = t_sub["close"].to_numpy(float)
        alive = []
        for cz in valid:
            zr = pd.to_datetime(cz.formed_at, utc=True) + s_dt
            sm = s_ts >= zr
            if sm.any():
                sc = s_cl[sm.to_numpy()]
                if (cz.side == "buy" and (sc < cz.lower).any()) or (cz.side == "sell" and (sc > cz.upper).any()):
                    continue
            tm = t_ts >= zr
            if tm.any():
                tc = t_cl[tm.to_numpy()]
                if (cz.side == "buy" and (tc < cz.lower).any()) or (cz.side == "sell" and (tc > cz.upper).any()):
                    continue
            alive.append(cz)
        if not alive:
            continue

        z = alive[-1]
        z_start = pd.Timestamp(z.formed_at) + s_dt
        if not any(
            pd.Timestamp(r["datetime"]) >= z_start and float(r["low"]) <= z.upper and float(r["high"]) >= z.lower
            for _, r in t_sub.tail(retest_win).iterrows()
        ):
            continue

        if not has_mss_displacement(
            t_sub.tail(45).reset_index(drop=True), z.side, displacement_atr=disp_mult, swing_window=swing_left
        ):
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        last_c, last_o = float(t_sub.iloc[-1]["close"]), float(t_sub.iloc[-1]["open"])
        chase = (last_c - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_c) / cur_atr
        if chase > max_chase or abs(last_c - last_o) / cur_atr > max_mss_body:
            continue

        entry, fill_msc, _ = stream.resolve_entry(z.side, bar_close, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, z.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, z.side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_sfp_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    min_pen: float,
    max_pen: float,
    min_wick: float,
    eqh_tol: float,
    buf_mult: float,
    primary_rr: float = PRIMARY_RR,
    allow_counter_setup: bool = True,
    min_pool_score: float = 0.0,
    exclude_htf_swing: bool = False,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    apply_antitrap_shield: bool = False,
    use_select_target: bool = True,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_open_utc = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_open_utc + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    day_arr = (t_open_utc.astype("int64") // 86_400_000_000_000).to_numpy(dtype=np.int64)
    hour_arr = t_open_utc.dt.hour.to_numpy(dtype=np.int8)

    n_bars = len(t_df)
    sw_low_mask = np.zeros(n_bars, dtype=bool)
    sw_high_mask = np.zeros(n_bars, dtype=bool)
    w_len = 2 * swing_left + 1
    if n_bars >= w_len:
        low_win = np.lib.stride_tricks.sliding_window_view(l_arr, w_len)
        high_win = np.lib.stride_tricks.sliding_window_view(h_arr, w_len)
        sw_low_mask[swing_left : n_bars - swing_left] = (l_arr[swing_left : n_bars - swing_left] <= low_win.min(axis=1))
        sw_high_mask[swing_left : n_bars - swing_left] = (h_arr[swing_left : n_bars - swing_left] >= high_win.max(axis=1))

    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_m: tuple[int, str | None, pd.DataFrame, list[float], list[float]] = (-1, None, pd.DataFrame(), [], [])
    cached_s_ctx: tuple[int, str | None, list[Any], pd.DataFrame, list[float], list[float]] = (-1, None, [], pd.DataFrame(), [], [])
    cached_htf_key: tuple[int, int] = (-1, -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    for i in range(i0, len(t_df)):
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        bar_close = t_cls.iloc[i]
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if _in_rollover(bar_close):
            continue

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            b_now = determine_structure_bias(m_sub_b, left=swing_left)
            m_sw = confirmed_swings(m_sub_b, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_b["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_b.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_b.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, b_now, m_sub_b, m_buys, m_sells)
        bias, m_sub = cached_m[1], cached_m[2]
        if bias is None:
            continue

        # Lọc nhanh không mất nghiệm (100% lossless): kiểm tra điều kiện râu từ chối & biên xuyên mỏ trước khi quét mỏ đa khung
        o_l, h_l, l_l, c_l = o_arr[i], h_arr[i], l_arr[i], c_arr[i]
        if bias == "buy":
            lo_p = l_l + min_pen * cur_atr
            hi_p = min(c_l - 1e-9, l_l + max_pen * cur_atr)
        else:
            lo_p = max(c_l + 1e-9, h_l - max_pen * cur_atr)
            hi_p = h_l - min_pen * cur_atr
        if lo_p > hi_p:
            continue
        rng_l = max(h_l - l_l, 1e-9)
        body_l = max(abs(c_l - o_l), 1e-9)
        rej_w = (min(o_l, c_l) - l_l) if bias == "buy" else (h_l - max(o_l, c_l))
        if rej_w <= 0 or ((rej_w / body_l) < min_wick and (rej_w / rng_l) < 0.35):
            continue

        if cached_s_ctx[0] != idx_s:
            s_sub_b = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_now = determine_structure_bias(s_sub_b.tail(60).reset_index(drop=True), left=swing_left)
            ext_now = _get_pit_external_pools(symbol, t_cls.iloc[i], s_sub_b)
            s_sw = confirmed_swings(s_sub_b, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_b["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_b.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_b.groupby(s_yw)["high"].max().tolist()
            cached_s_ctx = (idx_s, sb_now, ext_now, s_sub_b, s_buys, s_sells)
        sb_cached, ext_pools, s_sub = cached_s_ctx[1], cached_s_ctx[2], cached_s_ctx[3]
        if cached_htf_key != (idx_s, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s_ctx[4], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[4] + cached_s_ctx[5], dtype=np.float64)))
            cached_htf_key = (idx_s, idx_m)

        is_cnt_s = bool(sb_cached is not None and sb_cached != bias)
        dir_ok_s = (c_l > o_l) if bias == "buy" else (c_l < o_l)
        if is_cnt_s and ((not allow_counter_setup) or (not dir_ok_s)):
            continue

        cand_arr = htf_buy_arr if bias == "buy" else htf_sell_arr
        j_cand = int(np.searchsorted(cand_arr, lo_p, side="left"))
        hit_cand = (j_cand < len(cand_arr) and cand_arr[j_cand] <= hi_p)
        if not hit_cand:
            i_start = max(0, i - 119)
            i_sw_end = max(i_start, i - swing_left)
            sw_px = l_arr[i_start:i_sw_end][sw_low_mask[i_start:i_sw_end]] if bias == "buy" else h_arr[i_start:i_sw_end][sw_high_mask[i_start:i_sw_end]]
            if len(sw_px) >= 2:
                in_rng = sw_px[(sw_px >= lo_p) & (sw_px <= hi_p)]
                if len(in_rng) > 0:
                    tol_m = (eqh_tol + 0.05) * cur_atr
                    if any(int(np.sum(np.abs(sw_px - px) <= tol_m)) >= 2 for px in in_rng):
                        hit_cand = True
        if not hit_cand:
            i_start = max(0, i - 119)
            p_days = day_arr[i_start:i]
            p_hrs = hour_arr[i_start:i]
            cur_d = day_arr[i]
            cur_h = hour_arr[i]
            sess_lvls: list[float] = []
            u_days, u_cnts = np.unique(p_days, return_counts=True)
            valid_prev = u_days[(u_days < cur_d) & (u_cnts >= 8)]
            if len(valid_prev) > 0:
                pd_d = valid_prev[-1]
                pd_mask = (p_days == pd_d)
                sess_lvls.append(float(l_arr[i_start:i][pd_mask].min() if bias == "buy" else h_arr[i_start:i][pd_mask].max()))
                ny_m = pd_mask & (p_hrs >= 12) & (p_hrs < 21)
                if int(ny_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ny_m].min() if bias == "buy" else h_arr[i_start:i][ny_m].max()))
            td_mask = (p_days == cur_d)
            if cur_h >= 7:
                as_m = td_mask & (p_hrs < 7)
                if int(as_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][as_m].min() if bias == "buy" else h_arr[i_start:i][as_m].max()))
            if cur_h >= 12:
                ln_m = td_mask & (p_hrs >= 7) & (p_hrs < 12)
                if int(ln_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ln_m].min() if bias == "buy" else h_arr[i_start:i][ln_m].max()))
            hit_cand = any(lo_p <= px <= hi_p for px in sess_lvls)
        if not hit_cand:
            continue

        if live_cent_mode and _check_pit_news_blackout(symbol, bar_close, news_windows_msc):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        last_c = c_l
        req_score, guard_note = _get_pit_effective_min_pool_score(symbol, last_c, bar_close)
        if min_pool_score > 0:
            if flow_id in ("L2", "X5", "E1"):
                req_score = max(float(min_pool_score), float(req_score) if guard_note else 0.0)
            elif min_pool_score > req_score:
                req_score = float(min_pool_score)

        sfp = find_standalone_sfp_sweep(
            frame_trigger=t_sub,
            bias=bias,
            setup_frame=s_sub,
            macro_frame=m_sub,
            swing_left=swing_left,
            max_penetration_atr=max_pen,
            min_wick_body_ratio=min_wick,
            eqh_tolerance_atr=eqh_tol,
            min_pool_score=req_score,
            external_pools=ext_pools,
            min_penetration_atr=min_pen,
            allow_counter_setup=allow_counter_setup,
        )
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != bias:
            continue
        if exclude_htf_swing and sfp.liquidity_pool and "HTF Swing" in (sfp.liquidity_pool.name or ""):
            continue

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=pd.Timestamp(t_sub.iloc[-1]["datetime"]),
        )
        opp_tp = float(sfp.target_swing.price) if (sfp.target_swing is not None and sfp.target_swing.price > 0) else None
        entry, fill_msc, _ = stream.resolve_entry(sfp.side, bar_close, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, sfp.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            cand_opp_tp=opp_tp, use_select_target=use_select_target, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if apply_antitrap_shield:
            trap_code, trap_reason = check_smart_antitrap_shield(
                symbol, sfp.side, flow_id, t_sub,
                confirm_time=bar_close, has_mss=False, active_zone=None,
                setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left,
            )
            if trap_code and trap_reason:
                continue

        vol = _estimate_position_volume(symbol, sfp.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, sfp.side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        pool_lbl = sfp.liquidity_pool.name if sfp.liquidity_pool else "swing"
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=sfp.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=pool_lbl, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_ema_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    disp_mult: float = 0.45,
    max_body_mult: float = 1.80,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    london_ny_only: bool = True,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = True,
    max_macro_e21_counter_atr: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 55 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    ema21_s = t_df["close"].astype(float).ewm(span=21, adjust=False).mean()
    ema50_s = t_df["close"].astype(float).ewm(span=50, adjust=False).mean()
    t_atr_s = atr(t_df, 14)
    m_e21_ema = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_ema = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_ema = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    i0 = max(55, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row, prev = t_df.iloc[i], t_df.iloc[i - 1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if not (disp_mult * cur_atr <= body <= max_body_mult * cur_atr):
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=swing_left))
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        mb, sb = cached_m[1], cached_s[1]
        if mb is None or (align_setup and sb != mb):
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_ema[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_ema[idx_m - 1])
                m_e = float(m_e21_ema[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        e21, e50, prev_e21 = float(ema21_s.iloc[i]), float(ema50_s.iloc[i]), float(ema21_s.iloc[i - 1])
        if mb == "buy":
            touched = (l <= e21 + 0.15 * cur_atr) or (float(prev["low"]) <= prev_e21 + 0.15 * cur_atr)
            ok = e21 > e50 and touched and c > o and c > e21
        else:
            touched = (h >= e21 - 0.15 * cur_atr) or (float(prev["high"]) >= prev_e21 - 0.15 * cur_atr)
            ok = e21 < e50 and touched and c < o and c < e21
        if not ok:
            continue
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="ema_pullback", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note="ema_pullback", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    lookback: int = 20,
    disp_mult: float = 0.50,
    max_chase: float = 1.00,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    london_ny_only: bool = True,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = True,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < lookback + 15 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_s = atr(t_df, 14)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if body < disp_mult * cur_atr:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=swing_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if align_setup:
            if cached_s[0] != idx_s:
                cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
            if cached_s[1] != mb:
                continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (mb == "buy" and prev_c <= hi_box and c > hi_box and (c - hi_box) <= max_chase * cur_atr)
            or (mb == "sell" and prev_c >= lo_box and c < lo_box and (lo_box - c) <= max_chase * cur_atr)
        )
        if not ok:
            continue
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"bo_{lookback}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_v_reversal_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = 3,
    lookback: int = 18,
    disp_mult: float = 0.50,
    max_chase: float = 1.20,
    buf_mult: float = 0.75,
    primary_rr: float = PRIMARY_RR,
    min_stretch_atr: float = 1.0,
    max_macro_e21_overshoot_atr: float | None = None,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < lookback + 15 or len(s_raw) < 25 or len(m_raw) < 25:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_s = atr(t_df, 14)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    s_close_arr = s_df["close"].to_numpy(dtype=np.float64)
    s_high_arr = s_df["high"].to_numpy(dtype=np.float64)
    s_low_arr = s_df["low"].to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    eff_macro_left = int(macro_swing_left or swing_left)

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        if abs(c - o) < disp_mult * cur_atr:
            continue
        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 25 or idx_m < 25:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        side = cached_s[1]
        if side is None:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_m[1] == side:
            continue
        s_c = float(s_close_arr[idx_s - 1])
        s_e21 = float(s_e21_arr[idx_s - 1])
        if (side == "buy" and s_c <= s_e21) or (side == "sell" and s_c >= s_e21):
            continue
        if min_stretch_atr > 0.0 or max_macro_e21_overshoot_atr is not None:
            m_a = float(m_atr_arr[idx_m - 1])
            m_e = float(m_e21_arr[idx_m - 1])
            if not math.isfinite(m_a) or m_a <= 0:
                continue
            if min_stretch_atr > 0.0:
                if side == "buy":
                    stretch = (m_e - float(np.min(s_low_arr[max(0, idx_s - 24) : idx_s]))) / m_a
                else:
                    stretch = (float(np.max(s_high_arr[max(0, idx_s - 24) : idx_s])) - m_e) / m_a
                if stretch < min_stretch_atr:
                    continue
            if max_macro_e21_overshoot_atr is not None:
                ov_e21 = ((c - m_e) / m_a) if side == "buy" else ((m_e - c) / m_a)
                if ov_e21 > float(max_macro_e21_overshoot_atr):
                    continue

        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (side == "buy" and prev_c <= hi_box and c > hi_box and (c - hi_box) <= max_chase * cur_atr)
            or (side == "sell" and prev_c >= lo_box and c < lo_box and (lo_box - c) <= max_chase * cur_atr)
        )
        if not ok:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=side, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"v_bo_{lookback}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_swing_sweep_div_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    div_lookback_bars: int = 60,
    rsi_period: int = 14,
    min_rsi_diff: float = 2.0,
    rsi_extreme_low: float = 38.0,
    rsi_extreme_high: float = 62.0,
    min_rsi_mid_cool: float = 6.0,
    allow_double_sweep: bool = False,
    min_pen: float = 0.05,
    max_pen: float = 0.90,
    min_wick: float = 1.20,
    buf_mult: float = 0.75,
    primary_rr: float = PRIMARY_RR,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    """Mô phỏng Intact Swing-Sweep + Causal Wilder RSI-Extreme Divergence khớp 1:1 `app/experimental_flows.py`."""
    sw = max(1, int(swing_left))
    div_lb = max(15, int(div_lookback_bars))
    rsi_p = max(5, int(rsi_period))
    min_bars = max(div_lb + 5, rsi_p + 10, 2 * sw + 10)
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < min_bars or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    o_a = t_df["open"].to_numpy(dtype=np.float64)
    h_a = t_df["high"].to_numpy(dtype=np.float64)
    l_a = t_df["low"].to_numpy(dtype=np.float64)
    c_a = t_df["close"].to_numpy(dtype=np.float64)
    a_a = atr(t_df, 14).to_numpy(dtype=np.float64)
    r_a = wilder_rsi(t_df["close"].astype(float), period=rsi_p).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    n = len(t_df)
    w = 2 * sw + 1
    sw_lo = np.zeros(n, dtype=bool)
    sw_hi = np.zeros(n, dtype=bool)
    sw_lo[sw : n - sw] = l_a[sw : n - sw] <= np.lib.stride_tricks.sliding_window_view(l_a, w).min(axis=1)
    sw_hi[sw : n - sw] = h_a[sw : n - sw] >= np.lib.stride_tricks.sliding_window_view(h_a, w).max(axis=1)

    i0 = max(div_lb + 5, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    cached_s: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())
    cached_m: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())

    for i in range(i0, n):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        ak = float(a_a[i])
        if not math.isfinite(ak) or ak <= 0:
            continue

        o, h, l, c = float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i])
        rng, body = max(h - l, 1e-9), max(abs(c - o), 1e-9)
        bw, sw_w = min(o, c) - l, h - max(o, c)
        p_end = i - (sw + 1)
        p_start = max(rsi_p + 1, i - div_lb)
        if p_end <= p_start:
            continue

        cand_side: str | None = None
        swept_p1: int | None = None
        swept_px = 0.0
        if bw > 0 and (bw / body >= min_wick or bw / rng >= 0.35):
            for p1 in (np.nonzero(sw_lo[p_start:p_end])[0] + p_start)[::-1][:3]:
                pl = float(l_a[p1])
                mid_l = l_a[p1 + 1 : i]
                if allow_double_sweep:
                    mid_c = c_a[p1 + 1 : i]
                    eff_pl = min(pl, float(mid_l.min())) if len(mid_l) > 0 else pl
                    intact_ok = len(mid_c) == 0 or float(mid_c.min()) >= pl
                else:
                    eff_pl = pl
                    intact_ok = len(mid_l) == 0 or float(mid_l.min()) >= pl
                if intact_ok and l < eff_pl - min_pen * ak and c > pl and (pl - l) <= max_pen * ak:
                    cand_side = "buy"
                    swept_p1 = int(p1)
                    swept_px = pl
                    break
        if cand_side is None and sw_w > 0 and (sw_w / body >= min_wick or sw_w / rng >= 0.35):
            for p1 in (np.nonzero(sw_hi[p_start:p_end])[0] + p_start)[::-1][:3]:
                ph = float(h_a[p1])
                mid_h = h_a[p1 + 1 : i]
                if allow_double_sweep:
                    mid_c = c_a[p1 + 1 : i]
                    eff_ph = max(ph, float(mid_h.max())) if len(mid_h) > 0 else ph
                    intact_ok = len(mid_c) == 0 or float(mid_c.max()) <= ph
                else:
                    eff_ph = ph
                    intact_ok = len(mid_h) == 0 or float(mid_h.max()) <= ph
                if intact_ok and h > eff_ph + min_pen * ak and c < ph and (h - ph) <= max_pen * ak:
                    cand_side = "sell"
                    swept_p1 = int(p1)
                    swept_px = ph
                    break
        if cand_side is None or swept_p1 is None:
            continue

        rsi_p1 = float(r_a[swept_p1])
        rsi_cur = float(r_a[i])
        if cand_side == "buy":
            div_ok = (rsi_cur > rsi_p1 + min_rsi_diff) and (rsi_p1 <= rsi_extreme_low)
        else:
            div_ok = (rsi_cur < rsi_p1 - min_rsi_diff) and (rsi_p1 >= rsi_extreme_high)
        if not div_ok:
            continue

        if min_rsi_mid_cool > 0.0:
            mid_slice = r_a[swept_p1 + 1 : i]
            if len(mid_slice) == 0:
                continue
            mid_cool = (
                (float(np.nanmax(mid_slice)) - rsi_p1)
                if cand_side == "buy"
                else (rsi_p1 - float(np.nanmin(mid_slice)))
            )
            if not math.isfinite(mid_cool) or mid_cool < min_rsi_mid_cool:
                continue

        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 12 or idx_m < 12:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True))
        if cached_m[0] != idx_m:
            cached_m = (idx_m, m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True))
        s_sub = cached_s[1]
        m_sub = cached_m[1]

        z = SMCZone(
            lower=l if cand_side == "buy" else swept_px,
            upper=swept_px if cand_side == "buy" else h,
            side=cand_side,
            kind="sfp_sweep",
            formed_at=bc,
        )
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        entry, fill_msc, _ = stream.resolve_entry(cand_side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, cand_side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=sw, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, cand_side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, cand_side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, cand_side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=cand_side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"sw_div({rsi_p1:.0f}->{rsi_cur:.0f})", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def _scan_broken_liq_pools_fast(
    symbol: str,
    t_df: pd.DataFrame,
    s_df: pd.DataFrame,
    m_df: pd.DataFrame,
    t_cls: pd.Series,
    s_cls: list[pd.Timestamp],
    m_cls: list[pd.Timestamp],
    t_atr_arr: np.ndarray,
    i0: int,
    *,
    swing_left: int,
    eqh_tol: float,
    exclude_htf_swing: bool,
    min_disp_prefilter: float,
) -> dict[int, dict[str, Any]]:
    """Quét nhanh 100% không mất nghiệm (lossless O(1) prefilter) các cây nến đóng xuyên thủng mỏ thanh khoản cấp major."""
    t_open_utc = pd.to_datetime(t_df["datetime"], utc=True)
    o_a = t_df["open"].to_numpy(dtype=np.float64)
    h_a = t_df["high"].to_numpy(dtype=np.float64)
    l_a = t_df["low"].to_numpy(dtype=np.float64)
    c_a = t_df["close"].to_numpy(dtype=np.float64)
    day_arr = (t_open_utc.astype("int64") // 86_400_000_000_000).to_numpy(dtype=np.int64)
    hour_arr = t_open_utc.dt.hour.to_numpy(dtype=np.int8)

    n_bars = len(t_df)
    sw_low_mask = np.zeros(n_bars, dtype=bool)
    sw_high_mask = np.zeros(n_bars, dtype=bool)
    w_len = 2 * swing_left + 1
    if n_bars >= w_len:
        sw_low_mask[swing_left : n_bars - swing_left] = (
            l_a[swing_left : n_bars - swing_left] <= np.lib.stride_tricks.sliding_window_view(l_a, w_len).min(axis=1)
        )
        sw_high_mask[swing_left : n_bars - swing_left] = (
            h_a[swing_left : n_bars - swing_left] >= np.lib.stride_tricks.sliding_window_view(h_a, w_len).max(axis=1)
        )

    cached_m: tuple[int, Any, list[float], list[float]] = (-1, None, [], [])
    cached_s: tuple[int, Any, list[Any], list[float], list[float]] = (-1, None, [], [], [])
    cached_htf_key = (-1, -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    bar_info: dict[int, dict[str, Any]] = {}
    for i in range(max(25, i0), n_bars):
        bc = t_cls.iloc[i]
        a = float(t_atr_arr[i])
        if not math.isfinite(a) or a <= 0:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            m_sub_c = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            mb_c = determine_structure_bias(m_sub_c, left=swing_left)
            m_sw = confirmed_swings(m_sub_c, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_c["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_c.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_c.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, mb_c, m_buys, m_sells)
        if cached_s[0] != idx_s:
            s_sub_c = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_c = determine_structure_bias(s_sub_c.tail(80).reset_index(drop=True), left=swing_left)
            ext_now = _get_pit_external_pools(symbol, bc, s_sub_c)
            s_sw = confirmed_swings(s_sub_c, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_c["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_c.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_c.groupby(s_yw)["high"].max().tolist()
            cached_s = (idx_s, sb_c, ext_now, s_buys, s_sells)
        if cached_htf_key != (idx_s, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[2] + cached_s[3], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s[4], dtype=np.float64)))
            cached_htf_key = (idx_s, idx_m)

        o, h, l, c = float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i])
        prev_c = float(c_a[i - 1])
        body = abs(c - o)
        rng = max(h - l, 1e-9)

        broken: list[tuple[float, str, float, str, str]] = []
        if body >= min_disp_prefilter * a and ((c > o and c > prev_c) or (c < o and c < prev_c)):
            is_up = c > o
            lo_p = prev_c if is_up else c
            hi_p = c if is_up else prev_c
            cand_arr = htf_sell_arr if is_up else htf_buy_arr
            j_c = int(np.searchsorted(cand_arr, lo_p, side="left"))
            hit_cand = j_c < len(cand_arr) and cand_arr[j_c] <= hi_p
            if not hit_cand:
                i_st = max(0, i - 140)
                i_sw_e = max(i_st, i - swing_left)
                sw_px = h_a[i_st:i_sw_e][sw_high_mask[i_st:i_sw_e]] if is_up else l_a[i_st:i_sw_e][sw_low_mask[i_st:i_sw_e]]
                if len(sw_px) >= 2:
                    tol_m = (eqh_tol + 0.05) * a
                    in_rng = sw_px[(sw_px >= lo_p - tol_m) & (sw_px <= hi_p + tol_m)]
                    if len(in_rng) > 0 and any(int(np.sum(np.abs(sw_px - px) <= tol_m)) >= 2 for px in in_rng):
                        hit_cand = True
            if not hit_cand:
                i_st = max(0, i - 140)
                p_days = day_arr[i_st:i]
                p_hrs = hour_arr[i_st:i]
                cur_d, cur_h = day_arr[i], hour_arr[i]
                sess_lvls: list[float] = []
                u_days, u_cnts = np.unique(p_days, return_counts=True)
                valid_prev = u_days[(u_days < cur_d) & (u_cnts >= 8)]
                if len(valid_prev) > 0:
                    pd_m = p_days == valid_prev[-1]
                    sess_lvls.append(float(h_a[i_st:i][pd_m].max() if is_up else l_a[i_st:i][pd_m].min()))
                    ny_m = pd_m & (p_hrs >= 12) & (p_hrs < 21)
                    if int(ny_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][ny_m].max() if is_up else l_a[i_st:i][ny_m].min()))
                td_m = p_days == cur_d
                if cur_h >= 7:
                    as_m = td_m & (p_hrs < 7)
                    if int(as_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][as_m].max() if is_up else l_a[i_st:i][as_m].min()))
                if cur_h >= 12:
                    ln_m = td_m & (p_hrs >= 7) & (p_hrs < 12)
                    if int(ln_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][ln_m].max() if is_up else l_a[i_st:i][ln_m].min()))
                hit_cand = any(lo_p <= px <= hi_p for px in sess_lvls)
            if hit_cand:
                t_sub = t_df.iloc[max(0, i - 140) : i + 1].reset_index(drop=True)
                s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
                m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
                pools = find_liquidity_pools(
                    t_sub, s_sub, m_sub,
                    swing_left=swing_left,
                    eqh_tolerance_atr=eqh_tol,
                    external_pools=cached_s[2],
                )
                for p in pools:
                    if p.tier != "major":
                        continue
                    if exclude_htf_swing and "HTF Swing" in (p.name or ""):
                        continue
                    if p.side == "sell" and is_up and prev_c <= p.price < c:
                        broken.append((float(p.price), "buy", float(p.score), str(p.kind), str(p.name or p.kind)))
                    elif p.side == "buy" and (not is_up) and c < p.price <= prev_c:
                        broken.append((float(p.price), "sell", float(p.score), str(p.kind), str(p.name or p.kind)))

        bar_info[i] = {
            "bc": bc, "idx_s": idx_s, "idx_m": idx_m,
            "mb": cached_m[1], "sb": cached_s[1], "atr": a,
            "o": o, "h": h, "l": l, "c": c, "prev_c": prev_c,
            "body": body, "rng": rng, "broken": broken,
        }
    return bar_info


def backtest_liq_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    disp_mult: float,
    min_body_ratio: float,
    min_pen: float,
    max_chase: float,
    eqh_tol: float,
    min_pool_score: float,
    exclude_htf_swing: bool,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_setup_e21_stretch_atr: float | None = None,
    failed_pool_cooldown_hours: float = 0.0,
    min_opposing_htf_ob_room_r: float | None = None,
    htf_bias_tf: str | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 40 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    htf_df = pd.DataFrame()
    htf_cls: list[pd.Timestamp] = []
    htf_bias_cache: dict[int, str | None] = {}
    if htf_bias_tf:
        htf_raw = frames.get(htf_bias_tf, pd.DataFrame())
        if htf_raw is None or htf_raw.empty:
            return []
        htf_df = htf_raw.assign(datetime=pd.to_datetime(htf_raw["datetime"], utc=True)).sort_values("datetime").reset_index(drop=True)
        htf_cls = (htf_df["datetime"] + TIMEFRAMES[htf_bias_tf]).tolist()

    i_start = max(40, int(t_cls.searchsorted(start_utc)))
    bar_info = _scan_broken_liq_pools_fast(
        symbol, t_df, s_df, m_df, t_cls, s_cls, m_cls, t_atr_arr, i_start,
        swing_left=swing_left, eqh_tol=eqh_tol, exclude_htf_swing=exclude_htf_swing,
        min_disp_prefilter=disp_mult,
    )
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    recent_sl_pool_exits: list[tuple[pd.Timestamp, str, float, str]] = []
    pool_cd_delta = pd.Timedelta(hours=float(failed_pool_cooldown_hours)) if failed_pool_cooldown_hours > 0 else None

    for i in range(i_start, len(t_df)):
        inf = bar_info.get(i)
        if not inf or not inf["broken"]:
            continue
        bc: pd.Timestamp = inf["bc"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(int(bc.hour), london_ny_only=london_ny_only, session_start_utc=session_start_utc, session_end_utc=session_end_utc)) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        mb, sb = inf["mb"], inf["sb"]
        if mb is None or (align_setup and sb != mb):
            continue
        if htf_bias_tf:
            idx_h = bisect.bisect_right(htf_cls, bc)
            if idx_h < 12:
                continue
            if idx_h not in htf_bias_cache:
                htf_bias_cache[idx_h] = determine_structure_bias(
                    htf_df.iloc[max(0, idx_h - 80) : idx_h].reset_index(drop=True), left=swing_left
                )
            if htf_bias_cache[idx_h] != mb:
                continue
        a, body, rng = inf["atr"], inf["body"], inf["rng"]
        if body < disp_mult * a or (body / rng) < min_body_ratio:
            continue
        c, h, l = inf["c"], inf["h"], inf["l"]
        if max_setup_e21_stretch_atr is not None and inf["idx_s"] >= 21:
            s_a = float(s_atr_arr[inf["idx_s"] - 1])
            if math.isfinite(s_a) and s_a > 0:
                s_e = float(s_e21_arr[inf["idx_s"] - 1])
                st_v = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)
                if st_v > float(max_setup_e21_stretch_atr):
                    continue
        sl_prox_tol = (float(max_chase) + 0.5) * a
        cands = []
        for px, b_side, sc, _, name in inf["broken"]:
            if b_side != mb or sc < min_pool_score:
                continue
            if pool_cd_delta is not None and any(
                (ex_ts <= bc < ex_ts + pool_cd_delta)
                and ex_sd == mb
                and (ex_name == name or abs(ex_ep - px) <= sl_prox_tol)
                for ex_ts, ex_sd, ex_ep, ex_name in recent_sl_pool_exits
            ):
                continue
            pen = (c - px) / a if mb == "buy" else (px - c) / a
            if min_pen <= pen <= max_chase:
                cands.append((sc, -pen, px, name))
        if not cands:
            continue
        cands.sort(reverse=True)
        _, _, lvl_px, lvl_name = cands[0]

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, inf["idx_s"] - 80) : inf["idx_s"]].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, inf["idx_m"] - 80) : inf["idx_m"]].reset_index(drop=True)
        zl = min(l, lvl_px) if mb == "buy" else lvl_px
        zu = lvl_px if mb == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=mb, kind="liq_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        pit_walls_ext = _get_pit_external_pools(symbol, bc, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, mb, Decimal(str(round(entry, 5))), Decimal(str(round(risk, 5))),
            min_room_rr=Decimal("0.8"), htf_frame=s_sub, external_pools=pit_walls_ext,
        ):
            continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"liq_bo:{lvl_name}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if pool_cd_delta is not None and sim["outcome"] == "SL":
            recent_sl_pool_exits.append((sim["exit_utc"], mb, entry, lvl_name))
    return trades


def backtest_liq_flip_retest_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    disp_mult: float,
    retest_win: int,
    min_pen: float,
    retest_tol: float,
    max_pen: float,
    max_chase: float,
    eqh_tol: float,
    min_pool_score: float,
    exclude_htf_swing: bool,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_setup_e21_stretch_atr: float | None = None,
    failed_pool_cooldown_hours: float = 0.0,
    min_opposing_htf_ob_room_r: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 45 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    need_ob_gate = min_opposing_htf_ob_room_r is not None and min_opposing_htf_ob_room_r > 0
    h1_gate_df = pd.DataFrame()
    h1_gate_cls: list[pd.Timestamp] = []
    h4_gate_df = pd.DataFrame()
    h4_gate_cls: list[pd.Timestamp] = []
    if need_ob_gate:
        raw_h1 = frames.get("1h", pd.DataFrame())
        if not raw_h1.empty:
            h1_gate_df = raw_h1.sort_values("datetime").reset_index(drop=True)
            h1_gate_cls = (pd.to_datetime(h1_gate_df["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist()
        raw_h4 = frames.get("4h", pd.DataFrame())
        if not raw_h4.empty:
            h4_gate_df = raw_h4.sort_values("datetime").reset_index(drop=True)
            h4_gate_cls = (pd.to_datetime(h4_gate_df["datetime"], utc=True) + pd.Timedelta(hours=4)).tolist()

    retest_ttl = max(2, int(retest_win))
    i_start = max(45, int(t_cls.searchsorted(start_utc)))
    bar_info = _scan_broken_liq_pools_fast(
        symbol, t_df, s_df, m_df, t_cls, s_cls, m_cls, t_atr_arr, max(25, i_start - retest_ttl - 5),
        swing_left=swing_left, eqh_tol=eqh_tol, exclude_htf_swing=exclude_htf_swing,
        min_disp_prefilter=disp_mult,
    )
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until

    def _bar_bounces_flip(k: int, b_idx: int, px: float, side_b: str) -> bool:
        ak = float(t_atr_arr[k])
        if not math.isfinite(ak) or ak <= 0:
            return False
        ok_v, hk_v, lk_v, ck_v = float(o_arr[k]), float(h_arr[k]), float(l_arr[k]), float(c_arr[k])
        if (side_b == "buy" and ck_v <= ok_v) or (side_b == "sell" and ck_v >= ok_v):
            return False
        if abs(ck_v - ok_v) < 0.25 * ak:
            return False
        mid_c = c_arr[b_idx + 1 : k + 1]
        if side_b == "buy":
            if float(np.min(mid_c)) < px - max_pen * ak:
                return False
            dip_lo = min(lk_v, float(l_arr[k - 1])) if k - 1 > b_idx else lk_v
            if not (px - max_pen * ak <= dip_lo <= px + retest_tol * ak):
                return False
            return px < ck_v <= px + max_chase * ak
        if float(np.max(mid_c)) > px + max_pen * ak:
            return False
        spike_hi = max(hk_v, float(h_arr[k - 1])) if k - 1 > b_idx else hk_v
        if not (px - retest_tol * ak <= spike_hi <= px + max_pen * ak):
            return False
        return px - max_chase * ak <= ck_v < px

    for i in range(i_start, len(t_df)):
        inf = bar_info.get(i)
        if not inf:
            continue
        bc: pd.Timestamp = inf["bc"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(int(bc.hour), london_ny_only=london_ny_only, session_start_utc=session_start_utc, session_end_utc=session_end_utc)) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        mb, sb = inf["mb"], inf["sb"]
        if mb is None or (align_setup and sb != mb):
            continue
        a, o, h, l, c = inf["atr"], inf["o"], inf["h"], inf["l"], inf["c"]
        if (mb == "buy" and c <= o) or (mb == "sell" and c >= o):
            continue
        if abs(c - o) < 0.25 * a:
            continue

        best_flip: tuple[int, float, float, str] | None = None
        b_min = max(25, i - retest_ttl)
        for b in range(i - 2, b_min - 1, -1):
            b_inf = bar_info.get(b)
            if not b_inf or not b_inf["broken"]:
                continue
            b_atr = b_inf["atr"]
            if b_inf["body"] < disp_mult * b_atr:
                continue
            cands_b = []
            for px, b_side, sc, _, name in b_inf["broken"]:
                if b_side != mb or sc < min_pool_score:
                    continue
                b_pen = (b_inf["c"] - px) / b_atr if mb == "buy" else (px - b_inf["c"]) / b_atr
                if b_pen >= min_pen:
                    cands_b.append((sc, px, name))
            cands_b.sort(reverse=True)
            for sc, px, name in cands_b:
                if any(_bar_bounces_flip(k_prev, b, px, mb) for k_prev in range(b + 2, i)):
                    continue
                if _bar_bounces_flip(i, b, px, mb):
                    best_flip = (b, px, sc, name)
                    break
            if best_flip is not None:
                break

        if best_flip is None:
            continue
        _, lvl_px, _, lvl_name = best_flip
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, inf["idx_s"] - 80) : inf["idx_s"]].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, inf["idx_m"] - 80) : inf["idx_m"]].reset_index(drop=True)
        zl = min(l, lvl_px) if mb == "buy" else lvl_px
        zu = lvl_px if mb == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=mb, kind="liq_flip_retest", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        pit_walls_ext = _get_pit_external_pools(symbol, bc, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, mb, Decimal(str(round(entry, 5))), Decimal(str(round(risk, 5))),
            min_room_rr=Decimal("0.8"), htf_frame=s_sub, external_pools=pit_walls_ext,
        ):
            continue
        if need_ob_gate and risk > 0:
            opp_s = "buy" if mb == "sell" else "sell"
            min_ob_r = float(min_opposing_htf_ob_room_r)
            ob_blocked = False
            for df_gh, cls_gh in ((h1_gate_df, h1_gate_cls), (h4_gate_df, h4_gate_cls)):
                if df_gh.empty:
                    continue
                ix_h = bisect.bisect_right(cls_gh, bc) - 1
                if ix_h < 25:
                    continue
                sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
                for ob_z in find_order_blocks(sub_gh, opp_s, left=2):
                    edge_px = float(ob_z.upper) if mb == "sell" else float(ob_z.lower)
                    dist_px = (entry - edge_px) if mb == "sell" else (edge_px - entry)
                    if 0.0 < dist_px < min_ob_r * risk:
                        ob_blocked = True
                        break
                if ob_blocked:
                    break
            if ob_blocked:
                continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"liq_flip:{lvl_name}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def _ensure_tf_frame(frames: dict[str, pd.DataFrame], tf: str) -> pd.DataFrame:
    cur = frames.get(tf, pd.DataFrame())
    if cur is not None and not cur.empty:
        cur_first = pd.to_datetime(cur["datetime"].iloc[0], utc=True)
        cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True)
    else:
        cur_first = None
        cur_last = None
    if tf not in TIMEFRAMES:
        return cur if cur is not None else pd.DataFrame()
    target_dt = TIMEFRAMES[tf]
    for base_tf in ("1min", "3min", "5min", "9min", "15min", "45min", "1h", "3h", "4h"):
        base_df = frames.get(base_tf, pd.DataFrame())
        if base_df is None or base_df.empty or base_tf not in TIMEFRAMES:
            continue
        base_dt = TIMEFRAMES[base_tf]
        if target_dt > base_dt and (int(target_dt.total_seconds()) % int(base_dt.total_seconds()) == 0):
            base_first = pd.to_datetime(base_df["datetime"].iloc[0], utc=True)
            base_last = pd.to_datetime(base_df["datetime"].iloc[-1], utc=True)
            need_early = cur_first is None or (base_first + target_dt * 2 < cur_first)
            need_late = cur_last is None or (base_last > cur_last + target_dt)
            if not need_early and not need_late:
                continue
            b = base_df.assign(datetime=pd.to_datetime(base_df["datetime"], utc=True)).sort_values("datetime").set_index("datetime")
            agg: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
            if "volume" in b.columns:
                agg["volume"] = "sum"
            res = b.resample(tf).agg(agg).dropna(subset=["close"]).reset_index()
            if cur is not None and not cur.empty:
                # Ưu tiên giữ nến gốc từ MT5 (`cur` đặt sau với keep='last') và chỉ bù phần đầu/cuối còn thiếu
                cur_utc = cur.assign(datetime=pd.to_datetime(cur["datetime"], utc=True))
                merged = pd.concat([res, cur_utc], ignore_index=True)
                res = merged.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
            frames[tf] = res
            cur = res
            cur_first = pd.to_datetime(cur["datetime"].iloc[0], utc=True)
            cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True)
    return cur if cur is not None else pd.DataFrame()


def _merge_ohlcv_from_ticks(frames: dict[str, pd.DataFrame], stream: SymbolPriceStream, tfs: set[str]) -> None:
    """Dựng/bù các cây nến Bid mới nhất trực tiếp từ `parquet_ticks` nếu file OHLCV chưa kịp flush."""
    if len(stream.tick_msc) == 0:
        return
    tk_idx = pd.to_datetime(stream.tick_msc, unit="ms", utc=True)
    tk_ser = pd.Series(stream.tick_bid, index=tk_idx)
    for tf in sorted(tfs):
        if tf not in TIMEFRAMES:
            continue
        cur = frames.get(tf, pd.DataFrame())
        cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True) if (cur is not None and not cur.empty) else None
        if cur_last is not None and tk_idx[-1] <= cur_last + TIMEFRAMES[tf]:
            continue
        sub_ser = tk_ser[tk_idx >= (cur_last - TIMEFRAMES[tf] if cur_last is not None else tk_idx[0])]
        if sub_ser.empty:
            continue
        ohlc = sub_ser.resample(tf).ohlc().dropna(subset=["close"]).reset_index().rename(columns={"index": "datetime"})
        # Bỏ cây nến cuối nếu chưa đóng xong
        now_tk = tk_idx[-1]
        ohlc = ohlc[ohlc["datetime"] + TIMEFRAMES[tf] <= now_tk + pd.Timedelta(seconds=2)]
        if ohlc.empty:
            continue
        if cur is not None and not cur.empty:
            merged = pd.concat([cur.assign(datetime=pd.to_datetime(cur["datetime"], utc=True)), ohlc], ignore_index=True)
            frames[tf] = merged.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        else:
            frames[tf] = ohlc.reset_index(drop=True)


def _resolve_isolated_paper_db_path(symbol: str, flow_id: str, data_dir: Path | None = None) -> Path | None:
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    return resolve_flow_db_path(symbol, flow_id, base_dir)


def _expected_live_origins(symbol: str, flow_id: str) -> set[str | None]:
    fid = flow_id.strip().upper()
    s1 = core_slot_flow_id(symbol, 1)
    s2 = core_slot_flow_id(symbol, 2)
    if fid in (s1, "L1"):
        return set(core_slot_matching_origins(symbol, 1))
    if fid in (s2, "L2"):
        return set(core_slot_matching_origins(symbol, 2))
    aliases = {
        "X6": {"auto_x6", "auto_l8"},
        "X7": {"auto_x7", "auto_l9"},
        "X8": {"auto_x8", "auto_l10"},
        "O1": {"auto_o1", "auto_u1"},
        "O2": {"auto_o2", "auto_u2"},
    }
    return set(aliases.get(fid, {f"auto_{fid.lower()}"}))


def _resolve_db_carry_busy_until(
    symbol: str,
    flow_id: str,
    start_utc: pd.Timestamp,
    *,
    live_mode: bool,
    data_dir: Path | None = None,
) -> pd.Timestamp | None:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    max_close_ms: int | None = None

    live_db = base_dir / "paper_trading.sqlite3"
    if live_db.exists():
        st_live = PaperStore(live_db)
        expected_origins = _expected_live_origins(symbol, flow_id)
        for p in st_live.get_open_positions():
            if p.symbol.upper() == symbol.upper() and p.opened_at_msc < cutoff_ms:
                if st_live.get_position_origin(p.position_id) in expected_origins:
                    return pd.Timestamp("2099-12-31 00:00:00+00:00")
        for t in st_live.get_history(limit=200):
            if (
                t.position.symbol.upper() == symbol.upper()
                and t.position.opened_at_msc < cutoff_ms
                and t.closed_at_msc > cutoff_ms
            ):
                if st_live.get_position_origin(t.position.position_id) in expected_origins:
                    max_close_ms = t.closed_at_msc if max_close_ms is None else max(max_close_ms, t.closed_at_msc)

    iso_path = _resolve_isolated_paper_db_path(symbol, flow_id, data_dir=base_dir)
    if iso_path and iso_path.exists() and iso_path.resolve() != live_db.resolve():
        st_iso = PaperStore(iso_path)
        for p in st_iso.get_open_positions():
            if p.symbol.upper() == symbol.upper() and p.opened_at_msc < cutoff_ms:
                orig_iso = (st_iso.get_position_origin(p.position_id) or "").strip().lower()
                if orig_iso != "manual":
                    return pd.Timestamp("2099-12-31 00:00:00+00:00")
        for t in st_iso.get_history(limit=200):
            if (
                t.position.symbol.upper() == symbol.upper()
                and t.position.opened_at_msc < cutoff_ms
                and t.closed_at_msc > cutoff_ms
            ):
                orig_hist = (st_iso.get_position_origin(t.position.position_id) or "").strip().lower()
                if orig_hist != "manual":
                    max_close_ms = t.closed_at_msc if max_close_ms is None else max(max_close_ms, t.closed_at_msc)

    if max_close_ms is not None:
        return pd.Timestamp(max_close_ms, unit="ms", tz="UTC")
    return None


def _load_actual_db_trades(symbol: str, flow_id: str, start_utc: pd.Timestamp, data_dir: Path | None = None) -> list[str]:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    out: list[str] = []

    iso_path = _resolve_isolated_paper_db_path(symbol, flow_id, data_dir=base_dir)
    if iso_path and iso_path.exists():
        st_iso = PaperStore(iso_path)
        for p in st_iso.get_open_positions():
            if p.symbol.upper() == symbol.upper():
                ts = datetime.fromtimestamp(p.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                tag = "OPEN" if p.opened_at_msc >= cutoff_ms else "OPEN-CARRY"
                out.append(
                    f"[Paper] {tag} {p.side.upper()} @ {p.entry_price} (SL={p.stop_loss}, TP={p.take_profit}, {ts} VN)"
                )
        for t in st_iso.get_history(limit=50):
            if t.position.symbol.upper() == symbol.upper() and (
                t.position.opened_at_msc >= cutoff_ms or t.closed_at_msc >= cutoff_ms
            ):
                t_in = datetime.fromtimestamp(t.position.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                t_out = datetime.fromtimestamp(t.closed_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                sem = classify_close_outcome(
                    t.reason,
                    t.realized_pnl,
                    side=t.position.side,
                    entry_price=t.position.entry_price,
                    stop_loss=t.position.stop_loss,
                    symbol=t.position.symbol,
                )
                out.append(
                    f"[Paper] {t_in}->{t_out} VN {t.position.side.upper()} @ {t.position.entry_price} -> {t.exit_price} "
                    f"(SL={t.position.stop_loss}, TP={t.position.take_profit}) [{sem}: {float(t.realized_pnl):+.2f} USC]"
                )

    live_db = base_dir / "paper_trading.sqlite3"
    if live_db.exists():
        st_live = PaperStore(live_db)
        expected_origins = _expected_live_origins(symbol, flow_id)
        for p in st_live.get_open_positions():
            if p.symbol.upper() == symbol.upper():
                orig = st_live.get_position_origin(p.position_id)
                if orig in expected_origins:
                    ts = datetime.fromtimestamp(p.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                    tag = "OPEN" if p.opened_at_msc >= cutoff_ms else "OPEN-CARRY"
                    out.append(
                        f"[Live] {tag} {p.side.upper()} @ {p.entry_price} (SL={p.stop_loss}, TP={p.take_profit}, {ts} VN)"
                    )
        for t in st_live.get_history(limit=80):
            if t.position.symbol.upper() == symbol.upper() and (
                t.position.opened_at_msc >= cutoff_ms or t.closed_at_msc >= cutoff_ms
            ):
                orig = st_live.get_position_origin(t.position.position_id)
                if orig in expected_origins:
                    t_in = datetime.fromtimestamp(t.position.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                    t_out = datetime.fromtimestamp(t.closed_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                    sem = classify_close_outcome(
                        t.reason,
                        t.realized_pnl,
                        side=t.position.side,
                        entry_price=t.position.entry_price,
                        stop_loss=t.position.stop_loss,
                        symbol=t.position.symbol,
                    )
                    out.append(
                        f"[Live] {t_in}->{t_out} VN {t.position.side.upper()} @ {t.position.entry_price} -> {t.exit_price} "
                        f"(SL={t.position.stop_loss}, TP={t.position.take_profit}) [{sem}: {float(t.realized_pnl):+.2f} USD]"
                    )
    return out


DEFAULT_MANIFEST_DIR = ROOT / "data" / "backtest_runs"


def _git_commit_short_bt(root: Path) -> str:
    try:
        head = (root / ".git" / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref:"):
            ref_path = root / ".git" / head.split(":", 1)[1].strip()
            if ref_path.exists():
                return ref_path.read_text(encoding="utf-8").strip()[:8]
        return head[:8] or "unknown"
    except Exception:
        return "unknown"


def summarize_execution_source_split(trades: list[SimTrade]) -> dict[str, dict[str, Any]]:
    """Tách bạch hiệu suất giữa lệnh khớp trên Tick Bid/Ask thật và lệnh fallback OHLCV."""
    out: dict[str, dict[str, Any]] = {}
    for key, subset in (
        ("tick_exact", [t for t in trades if getattr(t, "tick_exact", False)]),
        ("ohlc_fallback", [t for t in trades if not getattr(t, "tick_exact", False)]),
    ):
        closed = [t for t in subset if t.outcome != "OPEN"]
        tp = sum(1 for t in subset if t.outcome == "TP")
        tr = sum(1 for t in subset if t.outcome == "TRAIL")
        be = sum(1 for t in subset if t.outcome == "BE")
        sl = sum(1 for t in subset if t.outcome == "SL")
        op = sum(1 for t in subset if t.outcome == "OPEN")
        gw = sum(float(t.r_mult) for t in closed if float(t.r_mult) > 0)
        gl = abs(sum(float(t.r_mult) for t in closed if float(t.r_mult) < 0))
        pf = round(gw / gl, 2) if gl > 1e-6 else (99.0 if gw > 0 else 0.0)
        wr = round((tp + tr) / len(closed) * 100.0, 1) if closed else None
        out[key] = {
            "n": len(subset),
            "closed_n": len(closed),
            "tp": tp,
            "trail": tr,
            "be": be,
            "sl": sl,
            "open": op,
            "wr_pct": wr,
            "pf": pf,
            "net_r": round(sum(float(t.r_mult) for t in subset), 2),
        }
    return out


def build_backtest_run_manifest(
    *,
    cli_args: str,
    start_utc: pd.Timestamp,
    config_snapshot: dict[str, Any],
    cost_model: dict[str, Any],
    data_quality_by_symbol: dict[str, Any],
    trades: list[SimTrade],
    portfolio_summary: dict[str, Any] | None = None,
    db_comparison_notes: list[dict[str, Any]] | None = None,
    now_utc: datetime | None = None,
    effective_config: dict[str, Any] | None = None,
    storage_identities: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Tạo hồ sơ chạy backtest bất biến phục vụ đối chiếu và tái lập hoàn toàn."""
    now = now_utc.astimezone(timezone.utc) if now_utc is not None else datetime.now(timezone.utc)
    cfg_raw = json.dumps(config_snapshot, sort_keys=True, ensure_ascii=False, default=str)
    cfg_sha = hashlib.sha256(cfg_raw.encode("utf-8")).hexdigest()
    run_id = f"run_{now:%Y%m%dT%H%M%SZ}_{cfg_sha[:8]}"
    return {
        "schema_version": 1,
        "run_id": run_id,
        "generated_at_utc": now.isoformat(),
        "generated_at_vn": now.astimezone(VN_TZ).strftime("%Y-%m-%d %H:%M:%S GMT+7"),
        "timezone": "Asia/Ho_Chi_Minh",
        "git_commit": _git_commit_short_bt(ROOT),
        "builder_version": BUILDER_VERSION,
        "scope": "continuous_history_signal_and_tick_lifecycle_parity",
        "cli_args": cli_args,
        "start_utc": start_utc.isoformat(),
        "config_sha256": cfg_sha,
        "config_snapshot": config_snapshot,
        "effective_config": effective_config or {},
        "storage_identities": storage_identities or [],        "cost_model": cost_model,
        "data_quality_by_symbol": data_quality_by_symbol,
        "execution_source_split": summarize_execution_source_split(trades),
        "portfolio_replay": portfolio_summary or {},
        "trades": [
            {
                "symbol": t.symbol,
                "flow_id": t.flow_id,
                "side": t.side,
                "entry_utc": t.entry_utc.isoformat(),
                "exit_utc": t.exit_utc.isoformat(),
                "entry": t.entry,
                "sl": t.sl,
                "final_sl": t.final_sl,
                "tp": t.tp,
                "final_tp": t.final_tp,
                "exit_px": t.exit_px,
                "risk": t.risk,
                "volume": t.volume,
                "outcome": t.outcome,
                "r_mult": round(float(t.r_mult), 4),
                "tick_exact": bool(t.tick_exact),
                "note": t.note,
                "lifecycle_note": t.lifecycle_note,
            }
            for t in trades
        ],
        "db_comparison_notes": db_comparison_notes or [],
    }


def save_backtest_run_manifest(
    manifest: dict[str, Any],
    manifest_dir: Path | None = None,
) -> Path:
    """Lưu bất biến hồ sơ backtest ra `data/backtest_runs/<run_id>.json` (không ghi đè run cũ)."""
    out_dir = Path(manifest_dir) if manifest_dir is not None else DEFAULT_MANIFEST_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    base_name = str(manifest.get("run_id") or f"run_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}")
    target = out_dir / f"{base_name}.json"
    suffix = 2
    while target.exists():
        target = out_dir / f"{base_name}_{suffix}.json"
        suffix += 1
    tmp = target.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(target)
    return target


def main() -> int:
    parser = argparse.ArgumentParser(description="Backtest Continuous-History Live-Parity (Tick + Lifecycle) cho toàn bộ 7 mã & 24 luồng.")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--flows", default="X1,X2,X3,X4,X5,X6,X7,X8,B1,B2,B3,B4,B5,B6,B7,J1,G1,G2,E1,E2,E3,T1,O1,O2")
    parser.add_argument("--since-vn", default=None, help="Mốc bắt đầu giờ VN, vd '2026-12-01 00:00'")
    parser.add_argument("--days", type=float, default=4.0, help="Số ngày lùi lại nếu không truyền --since-vn")
    parser.add_argument("--full", action="store_true", help="Chạy toàn bộ lịch sử OHLCV + Tick dài nhất sẵn có trong kho")
    parser.add_argument("--sync-mt5", action="store_true", help="Kéo nến mới nhất từ MT5 trước khi backtest")
    parser.add_argument("--compare-db", action="store_true", help="In đối chiếu với lệnh thực tế trong SQLite DB")
    parser.add_argument("--seed-carry-from-db", action="store_true", help="Nạp mốc bận vị thế OPEN-CARRY mở trước start_utc từ DB")
    parser.add_argument("--no-seed-carry", action="store_true", help="Tắt tự động nạp OPEN-CARRY khi dùng --compare-db")
    parser.add_argument("--no-save-manifest", action="store_true", help="Không lưu hồ sơ run bất biến vào data/backtest_runs/")
    parser.add_argument("--manifest-dir", default=None, help="Thư mục lưu hồ sơ run bất biến (tùy chọn)")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    wanted_flows = {f.strip().upper() for f in args.flows.split(",") if f.strip()}
    if args.full:
        start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
    elif args.since_vn:
        start_utc = pd.Timestamp(datetime.strptime(args.since_vn, "%Y-%m-%d %H:%M").replace(tzinfo=VN_TZ)).tz_convert("UTC")
    else:
        start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=args.days)

    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    exp_configs = _load_experimental_configs()
    all_tfs: set[str] = {"1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "3h", "4h", "1d"}
    if args.sync_mt5:
        _sync_mt5_frames(store, symbols, all_tfs)

    mode_hdr = "FULL HISTORY" if args.full else f"Từ {start_utc.tz_convert(VN_TZ).strftime('%d/%m/%Y %H:%M')} VN"
    print(f"=== BACKTEST TRUE LIVE-PARITY (TICK + LIFECYCLE) | {mode_hdr} ===")
    grand_trades = 0
    grand_r = 0.0
    grand_tp = grand_trail = grand_be = grand_sl = grand_open = 0
    all_sim_trades: list[SimTrade] = []
    config_snapshot: dict[str, Any] = {"symbols": {}, "experimental_flows": {}}
    cost_model: dict[str, Any] = {}
    data_quality_by_symbol: dict[str, Any] = {}
    db_comparison_notes: list[dict[str, Any]] = []
    live_state_store = PaperStore(ROOT / "data" / "paper_trading.sqlite3") if (ROOT / "data" / "paper_trading.sqlite3").exists() else None
    use_carry_seed = (bool(args.compare_db) or bool(args.seed_carry_from_db)) and not bool(args.no_seed_carry) and not bool(args.full)

    for sym in symbols:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        rp_sym = get_risk_profile(sym)
        cost_model[sym] = {
            "spread_cost_fallback": float(rp_sym.spread_cost),
            "slippage_cost_fallback": float(rp_sym.slippage_cost),
            "be_offset": float(rp_sym.be_offset),
            "commission_per_lot_usd": 0.0,
            "swap_model": "swap_free_exness_cent_unmodeled",
            "note": "Tick-exact dùng trực tiếp Bid/Ask; OHLC-fallback cộng spread_cost + slippage_cost.",
        }
        auto_st = (
            live_state_store.get_auto_state(sym)
            if (live_state_store is not None and live_state_store.has_symbol_auto_state(sym))
            else None
        )
        frames: dict[str, pd.DataFrame] = {}
        for tf in all_tfs:
            df_main = store.load_frame(tf, sym)
            df_tune = tuning_store.load_frame(tf, sym)
            if not df_main.empty and not df_tune.empty:
                m_df = pd.concat(
                    [
                        df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)),
                        df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True)),
                    ],
                    ignore_index=True,
                )
                frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
            elif not df_main.empty:
                frames[tf] = df_main
            else:
                frames[tf] = df_tune
        stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        _merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
        news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
        dq = stream.data_quality_summary(start_utc, is_24_7=bool(getattr(prof, "is_24_7", False)))
        data_quality_by_symbol[sym] = dq
        tk_tag = f"ticks={len(stream.tick_msc):,}" if len(stream.tick_msc) else "sub-bars"
        gap_tag = (
            f"max_gap={dq['max_intraday_tick_gap_sec']}s, gaps>120s={dq['stale_gaps_gt_120s_count']}"
            if dq["has_tick_data"]
            else "NO_TICKS"
        )
        print(f"\n--- {sym} ({tk_tag} | {gap_tag}) ---", flush=True)

        def _report_flow(fid: str, desc: str, trs: list[SimTrade], carry_until: pd.Timestamp | None = None) -> None:
            nonlocal grand_trades, grand_r, grand_tp, grand_trail, grand_be, grand_sl, grand_open
            net_r = sum(x.r_mult for x in trs)
            all_sim_trades.extend(trs)
            grand_trades += len(trs)
            grand_r += net_r
            w = sum(1 for x in trs if x.outcome == "TP")
            tr_cnt = sum(1 for x in trs if x.outcome == "TRAIL")
            be = sum(1 for x in trs if x.outcome == "BE")
            l = sum(1 for x in trs if x.outcome == "SL")
            op = sum(1 for x in trs if x.outcome == "OPEN")
            grand_tp += w
            grand_trail += tr_cnt
            grand_be += be
            grand_sl += l
            grand_open += op

            closed_trs = [x for x in trs if x.outcome != "OPEN"]
            n_cl = len(closed_trs)
            tp_pct = (w / n_cl * 100.0) if n_cl else 0.0
            pos_pct = ((w + tr_cnt) / n_cl * 100.0) if n_cl else 0.0
            gross_win = sum(x.r_mult for x in closed_trs if x.r_mult > 0)
            gross_loss = abs(sum(x.r_mult for x in closed_trs if x.r_mult < 0))
            pf_str = f"{gross_win / gross_loss:.2f}" if gross_loss > 1e-6 else ("inf" if gross_win > 0 else "0.00")
            eq_c = pk_c = mdd = 0.0
            for x in closed_trs:
                eq_c += x.r_mult
                pk_c = max(pk_c, eq_c)
                mdd = max(mdd, pk_c - eq_c)
            avg_sl = float(np.mean([x.risk for x in trs])) if trs else 0.0
            avg_tp = float(np.mean([abs(x.tp - x.entry) for x in trs])) if trs else 0.0
            span_txt = f"{trs[0].entry_utc.strftime('%d/%m')}->{trs[-1].entry_utc.strftime('%d/%m')}" if trs else "-"
            print(
                f"  [{fid:3s}] {desc:36s} | n={len(trs):2d} ({w}TP/{tr_cnt}TR/{be}BE/{l}SL/{op}OP) | "
                f"TP%={tp_pct:4.1f}% Win%={pos_pct:4.1f}% PF={pf_str:>4s} DD={mdd:4.2f}R | "
                f"AvgSL={avg_sl:g} AvgTP={avg_tp:g} [{span_txt}] | Net={net_r:+.2f}R",
                flush=True,
            )
            shown_trs = trs[-6:] if (args.full and len(trs) > 8) else trs
            if args.full and len(trs) > len(shown_trs):
                print(f"      ... (ẩn {len(trs) - len(shown_trs)} lệnh trước đó, hiển thị {len(shown_trs)} lệnh gần nhất)", flush=True)
            for x in shown_trs:
                en_vn = x.entry_utc.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                ex_vn = x.exit_utc.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                tp_chg = f"->{x.final_tp:g}" if abs(x.final_tp - x.tp) > 1e-6 else ""
                sl_chg = f"->{x.final_sl:g}" if abs(x.final_sl - x.sl) > 1e-6 else ""
                src_lbl = "TICK" if x.tick_exact else "OHLC"
                print(
                    f"      BT[{src_lbl}]: {en_vn}->{ex_vn} VN {x.side.upper():4s} {x.volume:.2f}lot @ {x.entry:g} -> {x.exit_px:g} "
                    f"(SL={x.sl:g}{sl_chg}, TP={x.tp:g}{tp_chg}) => {x.outcome} ({x.r_mult:+.2f}R) [{x.note} | {x.lifecycle_note}]",
                    flush=True,
                )
            if carry_until is not None:
                if carry_until.year >= 2099:
                    carry_txt = "Đang giữ vị thế OPEN-CARRY mở từ phiên trước suốt cửa sổ kiểm toán"
                else:
                    carry_vn = carry_until.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                    carry_txt = f"Bận vị thế nối ca (OPEN-CARRY) tới {carry_vn} VN"
                print(f"      Carry   : {carry_txt}", flush=True)
            if args.compare_db:
                db_rows = _load_actual_db_trades(sym, fid, start_utc)
                for row in db_rows:
                    print(f"      DB      : {row}", flush=True)
                if db_rows or carry_until is not None:
                    db_comparison_notes.append({
                        "symbol": sym,
                        "flow_id": fid,
                        "db_rows": db_rows,
                        "carry_busy_until_utc": carry_until.isoformat() if carry_until is not None else None,
                        "caveat": "Backtest liên tục từ start_utc; khi bật --compare-db hệ thống tự nạp mốc bận OPEN-CARRY từ DB của luồng.",
                    })

        slot1_id = core_slot_flow_id(sym, 1)
        slot2_id = core_slot_flow_id(sym, 2)
        want_slot1 = (slot1_id in wanted_flows) or ("L1" in wanted_flows)
        want_slot2 = (slot2_id in wanted_flows) or ("L2" in wanted_flows)

        if want_slot1 and prof.enable_luong_1:
            l1_ob_only = (
                bool(auto_st.l1_ob_only)
                if (auto_st is not None and getattr(auto_st, "l1_ob_only", None) is not None)
                else bool(prof.l1_ob_only)
            )
            l1_comp = bool(getattr(prof, "l1_composite_poi", False))
            l1_align = (
                bool(auto_st.l1_align_setup)
                if (auto_st is not None and getattr(auto_st, "l1_align_setup", None) is not None)
                else bool(getattr(prof, "l1_align_setup", False))
            )
            l1_lon_ny = (
                bool(auto_st.l1_london_ny_only)
                if (auto_st is not None and getattr(auto_st, "l1_london_ny_only", None) is not None)
                else bool(getattr(prof, "l1_london_ny_only", False))
            )
            l1_poi = "composite_poi" if l1_comp else ("ob_only" if l1_ob_only else "ob_and_fvg")
            l1_trig = (auto_st.trigger_tf if (auto_st and auto_st.trigger_tf) else None) or prof.trigger_tf
            l1_setup = (auto_st.setup_tf if (auto_st and auto_st.setup_tf) else None) or prof.setup_tf
            l1_macro = (auto_st.macro_tf if (auto_st and auto_st.macro_tf) else None) or prof.macro_tf
            l1_disp = float(auto_st.displacement_mult) if auto_st else prof.default_displacement_mult
            l1_buf = float(auto_st.buffer_atr_mult) if auto_st else prof.default_buffer_atr_mult
            l1_sw = int(auto_st.swing_left) if auto_st else prof.default_swing_left
            l1_rr = (
                float(auto_st.primary_rr)
                if (auto_st is not None and getattr(auto_st, "primary_rr", None) is not None)
                else float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
            )
            l1_max_chase = (
                float(auto_st.max_chase_atr)
                if (auto_st is not None and getattr(auto_st, "max_chase_atr", None) is not None)
                else float(getattr(prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
            )
            l1_max_mss_body = (
                float(auto_st.max_mss_body_atr)
                if (auto_st is not None and getattr(auto_st, "max_mss_body_atr", None) is not None)
                else float(L1_MAX_MSS_BODY_ATR)
            )
            for _tf in (l1_trig, l1_setup, l1_macro, "15min"):
                _ensure_tf_frame(frames, _tf)

            def _pick_ov(db_attr: str, prof_attr: str) -> Any:
                v_db = getattr(auto_st, db_attr, None) if auto_st is not None else None
                return v_db if v_db is not None else getattr(prof, prof_attr, None)

            l1_sl_tp_ov = {
                "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
                "sl_min_dist": _pick_ov("l1_sl_min_dist", "l1_sl_min_dist"),
                "sl_max_dist": _pick_ov("l1_sl_max_dist", "l1_sl_max_dist"),
                "max_sl_atr": _pick_ov("l1_max_sl_atr", "l1_max_sl_atr"),
                "max_sl_chase_atr": _pick_ov("l1_max_sl_chase_atr", "l1_max_sl_chase_atr"),
                "tp_floor_override": _pick_ov("l1_tp_floor", "l1_tp_floor"),
                "tp_ceiling_override": _pick_ov("l1_tp_ceiling", "l1_tp_ceiling"),
            }
            l1_is_live = (
                bool(auto_st.l1_live_mode)
                if (auto_st is not None and getattr(auto_st, "l1_live_mode", None) is not None)
                else bool(getattr(prof, "l1_live_mode", False))
            )
            config_snapshot["symbols"].setdefault(sym, {})[slot1_id] = {
                "trigger_tf": l1_trig, "setup_tf": l1_setup, "macro_tf": l1_macro,
                "displacement_mult": l1_disp, "buffer_atr_mult": l1_buf,
                "swing_left": l1_sw, "primary_rr": l1_rr,
                "max_chase_atr": l1_max_chase, "max_mss_body_atr": l1_max_mss_body,
                "ob_only": l1_ob_only, "composite_poi": l1_comp, "align_setup": l1_align, "london_ny_only": l1_lon_ny,
                "sl_tp_overrides": l1_sl_tp_ov, "live_cent_mode": l1_is_live,
            }
            l1_cnt_e21 = getattr(prof, "l1_max_macro_e21_counter_atr", None)
            carry_s1 = _resolve_db_carry_busy_until(sym, slot1_id, start_utc, live_mode=l1_is_live) if use_carry_seed else None
            t1 = backtest_l1_v2_flow(
                sym, l1_trig, l1_setup, l1_macro, frames, stream, news_wins, start_utc,
                ob_only=l1_ob_only, composite_poi=l1_comp, swing_left=l1_sw, disp_mult=l1_disp,
                buf_mult=l1_buf, primary_rr=l1_rr, align_setup=l1_align,
                london_ny_only=l1_lon_ny, max_chase=l1_max_chase, max_mss_body=l1_max_mss_body,
                max_macro_e21_counter_atr=l1_cnt_e21,
                live_cent_mode=l1_is_live, sl_tp_overrides=l1_sl_tp_ov,
                carry_busy_until=carry_s1,
            )
            for _x in t1:
                _x.flow_id = slot1_id
            _report_flow(slot1_id, f"{l1_poi} ({l1_trig}/{l1_setup}/{l1_macro})", t1, carry_until=carry_s1)

        if want_slot2 and prof.enable_luong_2:
            l2_trig = (auto_st.l2_trigger_tf if auto_st else None) or prof.l2_trigger_tf or prof.trigger_tf
            l2_setup = (auto_st.l2_setup_tf if auto_st else None) or prof.l2_setup_tf or prof.setup_tf
            l2_macro = (auto_st.l2_macro_tf if auto_st else None) or prof.l2_macro_tf or prof.macro_tf
            l2_sw = int(auto_st.l2_swing_left) if auto_st else (prof.l2_default_swing_left or prof.default_swing_left)
            l2_min_pen = float(auto_st.l2_min_penetration_atr) if auto_st else (prof.l2_default_min_penetration_atr or 0.025)
            l2_max_pen = float(auto_st.max_penetration_atr) if auto_st else prof.default_max_penetration_atr
            l2_wick = float(auto_st.min_wick_body_ratio) if auto_st else prof.default_min_wick_body_ratio
            l2_eqh = float(auto_st.eqh_tolerance_atr) if auto_st else prof.default_eqh_tolerance_atr
            l2_buf = float(auto_st.l2_buffer_atr_mult) if auto_st else (prof.l2_default_buffer_atr_mult or prof.default_buffer_atr_mult)
            l2_rr = float(auto_st.l2_primary_rr) if auto_st else (getattr(prof, "l2_default_primary_rr", None) or PRIMARY_RR)
            l2_min_opp = (
                float(auto_st.l2_min_opposing_rr)
                if (auto_st is not None and getattr(auto_st, "l2_min_opposing_rr", None) is not None)
                else float(getattr(prof, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR)
            )
            l2_max_opp = (
                float(auto_st.l2_max_opposing_rr)
                if (auto_st is not None and getattr(auto_st, "l2_max_opposing_rr", None) is not None)
                else float(getattr(prof, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR)
            )
            l2_min_sc = float(auto_st.l2_min_pool_score or 0.0) if (auto_st and auto_st.l2_min_pool_score is not None) else float(prof.l2_default_min_pool_score or 0.0)
            l2_cnt = bool(auto_st.l2_allow_counter_setup) if (auto_st and auto_st.l2_allow_counter_setup is not None) else prof.allow_l2_counter_setup
            l2_excl_htf = (
                bool(auto_st.l2_exclude_htf_swing)
                if (auto_st is not None and getattr(auto_st, "l2_exclude_htf_swing", None) is not None)
                else bool(getattr(prof, "l2_exclude_htf_swing", False))
            )
            l2_is_live = (
                bool(auto_st.l2_live_mode)
                if (auto_st is not None and getattr(auto_st, "l2_live_mode", None) is not None)
                else bool(getattr(prof, "l2_live_mode", False))
            )

            def _pick_l2_ov(db_attr: str, prof_attr: str) -> Any:
                v_db = getattr(auto_st, db_attr, None) if auto_st is not None else None
                return v_db if v_db is not None else getattr(prof, prof_attr, None)

            l2_sl_tp_ov = {
                "min_opp_rr": l2_min_opp,
                "max_opp_rr": l2_max_opp,
                "buffer_cap_atr": getattr(prof, "l2_buffer_cap_atr", None),
                "sl_min_dist": _pick_l2_ov("l2_sl_min_dist", "l2_sl_min_dist"),
                "sl_max_dist": _pick_l2_ov("l2_sl_max_dist", "l2_sl_max_dist"),
                "max_sl_atr": _pick_l2_ov("l2_max_sl_atr", "l2_max_sl_atr"),
                "max_sl_chase_atr": _pick_l2_ov("l2_max_sl_chase_atr", "l2_max_sl_chase_atr"),
                "tp_floor_override": _pick_l2_ov("l2_tp_floor", "l2_tp_floor"),
                "tp_ceiling_override": _pick_l2_ov("l2_tp_ceiling", "l2_tp_ceiling"),
            }
            config_snapshot["symbols"].setdefault(sym, {})[slot2_id] = {
                "trigger_tf": l2_trig, "setup_tf": l2_setup, "macro_tf": l2_macro,
                "swing_left": l2_sw, "min_pen": l2_min_pen, "max_pen": l2_max_pen,
                "min_wick": l2_wick, "eqh_tol": l2_eqh, "buffer_atr_mult": l2_buf,
                "primary_rr": l2_rr, "min_pool_score": l2_min_sc,
                "exclude_htf_swing": l2_excl_htf, "sl_tp_overrides": l2_sl_tp_ov,
                "live_cent_mode": l2_is_live,
            }
            for _tf in (l2_trig, l2_setup, l2_macro, "15min"):
                _ensure_tf_frame(frames, _tf)
            l2_lon_ny = bool(getattr(prof, "l2_london_ny_only", False))
            carry_s2 = _resolve_db_carry_busy_until(sym, slot2_id, start_utc, live_mode=l2_is_live) if use_carry_seed else None
            t2 = backtest_sfp_flow(
                sym, slot2_id, l2_trig, l2_setup, l2_macro, frames, stream, news_wins, start_utc,
                swing_left=l2_sw, min_pen=l2_min_pen, max_pen=l2_max_pen,
                min_wick=l2_wick, eqh_tol=l2_eqh, buf_mult=l2_buf, primary_rr=l2_rr,
                allow_counter_setup=l2_cnt, min_pool_score=l2_min_sc,
                exclude_htf_swing=l2_excl_htf, london_ny_only=l2_lon_ny,
                apply_antitrap_shield=l2_is_live, use_select_target=True, live_cent_mode=l2_is_live,
                sl_tp_overrides=l2_sl_tp_ov,
                carry_busy_until=carry_s2,
            )
            _report_flow(slot2_id, f"sfp_sweep ({l2_trig}/{l2_setup}/{l2_macro})", t2, carry_until=carry_s2)

        for cfg in exp_configs:
            if cfg.flow_id not in wanted_flows or cfg.symbol.upper() != sym.upper() or not cfg.enabled:
                continue
            for _tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
                _ensure_tf_frame(frames, _tf)
            if cfg.poi_kind == "liq_breakout" and cfg.htf_bias_tf:
                _ensure_tf_frame(frames, cfg.htf_bias_tf)
            cfg_sl_tp_ov = {
                "buffer_cap_atr": cfg.buffer_cap_atr,
                "sl_min_dist": cfg.sl_min_dist,
                "sl_max_dist": cfg.sl_max_dist,
                "max_sl_atr": cfg.max_sl_atr,
                "max_sl_chase_atr": cfg.max_sl_chase_atr,
                "tp_floor_override": cfg.tp_floor,
                "tp_ceiling_override": cfg.tp_ceiling,
            }
            carry_exp = _resolve_db_carry_busy_until(sym, cfg.flow_id, start_utc, live_mode=bool(cfg.live_mode)) if use_carry_seed else None
            if cfg.poi_kind == "sfp_sweep":
                tx = backtest_sfp_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
                    min_wick=cfg.min_wick_body_ratio, eqh_tol=cfg.eqh_tolerance_atr,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    allow_counter_setup=cfg.allow_counter_setup,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    apply_antitrap_shield=False, use_select_target=False, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "ema_pullback":
                tx = backtest_ema_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "range_breakout":
                tx = backtest_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "v_reversal_breakout":
                tx = backtest_v_reversal_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
                    lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, min_stretch_atr=cfg.min_stretch_atr,
                    max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "swing_sweep_div":
                tx = backtest_swing_sweep_div_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    div_lookback_bars=cfg.div_lookback_bars,
                    rsi_period=cfg.rsi_period,
                    min_rsi_diff=cfg.min_rsi_diff,
                    rsi_extreme_low=cfg.rsi_extreme_low,
                    rsi_extreme_high=cfg.rsi_extreme_high,
                    min_rsi_mid_cool=cfg.min_rsi_mid_cool,
                    allow_double_sweep=bool(getattr(cfg, "allow_double_sweep", False)),
                    min_pen=cfg.min_penetration_atr,
                    max_pen=cfg.max_penetration_atr,
                    min_wick=cfg.min_wick_body_ratio,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "liq_breakout":
                tx = backtest_liq_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult,
                    min_body_ratio=cfg.min_body_ratio,
                    min_pen=cfg.min_penetration_atr,
                    max_chase=cfg.max_chase_atr,
                    eqh_tol=cfg.eqh_tolerance_atr,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    align_setup=cfg.align_setup_bias,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                    failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
                    htf_bias_tf=cfg.htf_bias_tf,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            elif cfg.poi_kind == "liq_flip_retest":
                tx = backtest_liq_flip_retest_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult,
                    retest_win=cfg.retest_window_bars,
                    min_pen=cfg.min_penetration_atr,
                    retest_tol=cfg.retest_tol_atr,
                    max_pen=cfg.max_penetration_atr,
                    max_chase=cfg.max_chase_atr,
                    eqh_tol=cfg.eqh_tolerance_atr,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    align_setup=cfg.align_setup_bias,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            else:
                tx = backtest_experimental_poi_flow(
                    sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr, zone_ttl_bars=cfg.zone_ttl_bars,
                    retest_win=cfg.retest_window_bars,
                    london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                )
            config_snapshot["experimental_flows"][cfg.flow_id] = asdict(cfg)
            _report_flow(cfg.flow_id, f"{cfg.poi_kind} ({cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf})", tx, carry_until=carry_exp)

    print(
        f"\n=== TỔNG CỘNG (cộng từng flow độc lập, KHÔNG qua cổng danh mục; xem PORTFOLIO REPLAY bên dưới để có kết quả danh mục): {grand_trades} lệnh "
        f"({grand_tp} TP | {grand_trail} TRAIL | {grand_be} BE | {grand_sl} SL | {grand_open} OPEN) | Net = {grand_r:+.2f}R ==="
    )
    replay_summary: dict[str, Any] = {}
    if all_sim_trades:
        replay_res = replay_portfolio(all_sim_trades)
        print(format_replay_report(replay_res))
        replay_summary = {
            "accepted": len(replay_res.accepted),
            "rejected": len(replay_res.rejected),
            "net_r_accepted": round(replay_res.net_r_accepted, 2),
            "final_equity": round(replay_res.final_equity, 2),
            "return_pct": round(replay_res.return_pct, 2),
            "max_drawdown_pct": round(replay_res.max_drawdown_pct, 2),
            "peak_open": replay_res.peak_open,
            "peak_open_risk_pct": round(replay_res.peak_open_risk_pct, 2),
        }
    split = summarize_execution_source_split(all_sim_trades)
    print(
        f"=== TÁCH NGUỒN GIÁ: TICK-EXACT n={split['tick_exact']['n']} (WR={split['tick_exact']['wr_pct']}%, PF={split['tick_exact']['pf']}, Net={split['tick_exact']['net_r']:+.2f}R) "
        f"| OHLC-FALLBACK n={split['ohlc_fallback']['n']} (WR={split['ohlc_fallback']['wr_pct']}%, PF={split['ohlc_fallback']['pf']}, Net={split['ohlc_fallback']['net_r']:+.2f}R) ==="
    )
    print("=== MÔ HÌNH CHI PHÍ: Exness Cent Zero-Commission ($0/lot), Swap-Free; Tick dùng trực tiếp Bid/Ask, OHLC fallback cộng spread_cost + slippage_cost ===")
    if not args.no_save_manifest:
        cli_txt = " ".join(sys.argv)
        eff_snapshot = resolve_effective_config_snapshot()
        if eff_snapshot.degraded:
            print(f"=== CẢNH BÁO CONFIG_DEGRADED: {'; '.join(eff_snapshot.degraded_reasons)} ===")
        flow_ids_seen = sorted({(t.symbol, t.flow_id) for t in all_sim_trades})
        storage_ids: list[dict[str, Any]] = []
        for sym_i, fid_i in flow_ids_seen:
            ident = resolve_flow_storage_identity(sym_i, fid_i, ROOT / "data")
            if ident is not None:
                storage_ids.append(ident.to_manifest())
        manifest = build_backtest_run_manifest(
            cli_args=cli_txt,
            start_utc=start_utc,
            config_snapshot=config_snapshot,
            cost_model=cost_model,
            data_quality_by_symbol=data_quality_by_symbol,
            trades=all_sim_trades,
            portfolio_summary=replay_summary,
            db_comparison_notes=db_comparison_notes,
            effective_config=eff_snapshot.to_manifest(),
            storage_identities=storage_ids,
        )
        m_dir = Path(args.manifest_dir) if args.manifest_dir else None
        saved_path = save_backtest_run_manifest(manifest, manifest_dir=m_dir)
        print(f"=== ĐÃ LƯU RUN MANIFEST BẤT BIẾN: {saved_path} (sha256={manifest['config_sha256'][:12]}) ===")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

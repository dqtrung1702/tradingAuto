"""Backtest đối chiếu chuẩn 1:1 với thực tế (True Live-Parity) cho 5 mã & 10 luồng (L1–L10).

Khớp 100% vật lý khớp lệnh & vòng đời vị thế của MT5 Live / Paper (`app/smc_auto.py`, `app/live_trading.py`, `app/experimental_flows.py`, `app/smc_risk.py`):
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
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    get_risk_profile,
    get_symbol_profile,
)
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    TIMEFRAMES,
    load_all_flow_overrides,
)
from app.indicators import atr
from app.liquidity import LiquidityPool, Zone, build_pools_for_frame
from app import liquidity_context
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.paper_trading import SymbolSpec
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
    check_sfp_sweep_trigger,
    check_smart_antitrap_shield,
    confirmed_swings,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_fvgs,
    find_institutional_pois,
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
            risk_fraction=Decimal("0.02"),
            spec=spec,
            profit_to_usd=prof_to_usd,
        )
    except Exception:
        return spec.volume_min


def _precompute_news_windows_msc(symbol: str) -> list[tuple[int, int, str]]:
    """Đọc sẵn các cửa sổ `news_blackout_windows` áp dụng cho `symbol` thành `(start_msc, end_msc, title)`."""
    try:
        data = liquidity_context._load_daily_map_cached(None)
    except Exception:
        data = None
    if not data:
        return []
    sym_ccys = liquidity_context.resolve_symbol_currencies(symbol)
    out: list[tuple[int, int, str]] = []
    for win in data.get("news_blackout_windows", []):
        ccy = str(win.get("currency", "")).upper()
        if ccy and ccy not in sym_ccys and ccy != "ALL":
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
    overrides = load_all_flow_overrides()
    out: list[ExperimentalFlowConfig] = []
    for base in DEFAULT_EXPERIMENTAL_FLOWS:
        ov = overrides.get(base.flow_id, {})
        merged_dict = {**asdict(base), **{k: v for k, v in ov.items() if k in asdict(base)}}
        out.append(ExperimentalFlowConfig(**merged_dict))
    return out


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
    max_tf_scale = Decimal(str(round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)))
    tp_tf_scale = Decimal(str(round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)))
    eff_max_sl_atr = max_sl_atr if max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    atr_sl_cap = atr_d * Decimal(str(eff_max_sl_atr))

    if sl_min_dist is not None:
        min_dist = max(
            Decimal(str(sl_min_dist)),
            atr_d * Decimal(str(rp.atr_floor_mult)),
        )
    else:
        min_dist = max(
            Decimal(str(rp.abs_min_dist)),
            min(Decimal(str(rp.min_dist)), atr_d * Decimal(str(rp.atr_floor_mult))),
        )
    if sl_max_dist is not None:
        max_dist = Decimal(str(sl_max_dist))
    else:
        max_dist = Decimal(str(rp.max_dist)) * max_tf_scale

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

    tp_floor = Decimal(str(tp_floor_override)) if tp_floor_override is not None else Decimal(str(rp.tp_floor)) * tp_tf_scale
    tp_ceiling = Decimal(str(tp_ceiling_override)) if tp_ceiling_override is not None else Decimal(str(rp.tp_ceiling)) * tp_tf_scale
    rew_final = abs(target_d - entry_d)
    if rew_final > tp_ceiling:
        target_d = entry_d + tp_ceiling if side == "buy" else entry_d - tp_ceiling
    elif rew_final < tp_floor:
        target_d = entry_d + tp_floor if side == "buy" else entry_d - tp_floor

    if adjust_tp_barriers:
        try:
            target_d = liquidity_context.adjust_tp_for_htf_barriers(
                symbol,
                side,
                entry_d,
                target_d,
                cur_atr,
                min_reward=risk_d * Decimal("1.2"),
                htf_frame=setup_df,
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
            for w_st, w_en, w_title in news_windows_msc:
                if w_en < t_cur_val:
                    continue
                if w_st > t_end_val:
                    break
                i0 = int(np.searchsorted(rem_t, max(w_st, t_cur_val), side="left"))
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
                "tick_exact": is_tick,
            }

        if ev_kind == "BE":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            active_sl = float(new_sl_d)
            be_done = True
            events_log.append(f"BE1.2R(sl={active_sl:g})")
            # Kiểm tra từ tick kế tiếp (ev_idx + 1) giống MT5 xử lý modify lệnh sau tick hiện tại
            cur_idx = ev_idx + 1
            continue

        if ev_kind == "NEWS":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            active_sl = float(new_sl_d)
            be_done = True
            events_log.append(f"PreNewsBE[{news_title_hit[:18]}](sl={active_sl:g})")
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

            ext_ok, ext_sl, ext_tp, _ = check_momentum_tp_extension(
                side=side,  # type: ignore[arg-type]
                entry=entry_d,
                current_sl=cur_sl_d,
                current_tp=cur_tp_d,
                current_price=cur_px_d,
                frame_15m=f_mom,
                extension_count=ext_count,
                initial_risk=init_risk_d,
                opposing_levels=opposing_walls,
            )
            if ext_ok and ext_sl is not None and ext_tp is not None:
                did_part = False
                if ext_count == 0 and not partial_done:
                    part_vol, rem_vol = compute_partial_close_volume(cur_vol, spec.volume_min, spec.volume_step)
                    if part_vol > 0:
                        did_part = True
                        partial_done = True
                        part_r = ((ev_px - entry) / risk) if is_buy else ((entry - ev_px) / risk)
                        realized_r_weighted += float(part_vol / init_vol) * part_r
                        cur_vol = rem_vol
                        re_ok, re_sl, re_tp, _ = check_momentum_tp_extension(
                            side=side,  # type: ignore[arg-type]
                            entry=entry_d,
                            current_sl=cur_sl_d,
                            current_tp=cur_tp_d,
                            current_price=cur_px_d,
                            frame_15m=f_mom,
                            extension_count=ext_count,
                            initial_risk=init_risk_d,
                            opposing_levels=opposing_walls,
                            partial_closed=True,
                        )
                        if re_ok and re_sl is not None and re_tp is not None:
                            ext_sl, ext_tp = re_sl, re_tp
                        events_log.append(f"Part50%@{ev_px:g}")

                active_sl = float(_snap_dec(symbol, ext_sl))
                active_tp = float(_snap_dec(symbol, ext_tp))
                ext_count += 1
                be_done = True
                events_log.append(f"Ext{ext_count}(sl={active_sl:g},tp={active_tp:g})")
            elif ext_count == 0 and not defensive_locked:
                def_ok, def_sl, _ = check_defensive_profit_lock(
                    side=side,  # type: ignore[arg-type]
                    entry=entry_d,
                    current_sl=cur_sl_d,
                    current_tp=cur_tp_d,
                    current_price=cur_px_d,
                    frame_15m=f_mom,
                )
                if def_ok and def_sl is not None:
                    active_sl = float(_snap_dec(symbol, def_sl))
                    defensive_locked = True
                    be_done = True
                    events_log.append(f"DefLock38%(sl={active_sl:g})")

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
        "tick_exact": is_tick,
    }


def _opposing_macro_walls(symbol: str, side: str, htf_frame: pd.DataFrame) -> list[float]:
    try:
        opp_side = "sell" if side == "buy" else "buy"
        pools = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
        return [
            float(p.price)
            for p in pools
            if getattr(p, "side", None) == opp_side
            and str(getattr(p, "kind", "")).lower() in liquidity_context.MACRO_WALL_KINDS
        ]
    except Exception:
        return []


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
    swing_left: int,
    disp_mult: float,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
) -> list[SimTrade]:
    """Mô phỏng Luồng 1 V2 khớp 100% stateful `3-Zone Institutional POI Stack` của `SMCAutoEngine`."""
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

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

    warmup_cut = start_utc - pd.Timedelta(days=5)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))

    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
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
                )
                if pd.Timestamp(ep.zone.formed_at) < s_last_time
                and (not ob_only or ep.zone.kind == "order_block")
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
        if liquidity_context.check_news_blackout(symbol, bar_close) or _in_rollover(bar_close):
            continue
        if align_setup and cached_setup_struct != bias:
            continue

        retested_setups = []
        for it in active_stack:
            z = it["zone"]
            if ob_only and z.kind != "order_block":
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
            if chase_atr > L1_MAX_CHASE_ATR:
                continue
            retested_setups.append(it)

        if not retested_setups:
            continue
        retested_setups.sort(key=lambda s: (not s["has_ob_fvg_overlap"], s["dr_pos"] if bias == "buy" else -s["dr_pos"]))
        chosen_it = retested_setups[0]
        z_sel: SMCZone = chosen_it["zone"]

        body_atr = abs(c_t - o_t) / cur_atr
        dir_candle_ok = (c_t > o_t) if z_sel.side == "buy" else (c_t < o_t)
        if not L1_ALLOW_SFP_WITHOUT_MSS and (not dir_candle_ok or body_atr < disp_mult or body_atr > L1_MAX_MSS_BODY_ATR):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        has_mss = has_mss_displacement(t_sub, z_sel.side, displacement_atr=disp_mult, swing_window=swing_left)
        mss_ok = has_mss and (body_atr <= L1_MAX_MSS_BODY_ATR)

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
        sl_tp = _compute_live_sl_tp(
            symbol, "L1", z_sel.side, entry, z_sel, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=True, adjust_tp_barriers=True,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if liquidity_context.check_htf_wall_room_gate(
            symbol, z_sel.side, Decimal(str(entry)), Decimal(str(risk)), min_room_rr=Decimal("0.6"), htf_frame=s_sub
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
            momentum_df=t_df, momentum_close_msc=t_cls_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc,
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
    align_setup: bool = False,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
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

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s_zones: tuple[int, str | None, str | None, list[SMCZone]] = (-1, None, None, [])

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if london_ny_only and not (7 <= int(bar_close.hour) < 20):
            continue
        if _in_rollover(bar_close):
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
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, z.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, z.side, s_sub)
        f15 = frames.get("15min", t_df)
        f15_sorted = f15.sort_values("datetime").reset_index(drop=True) if not f15.empty else t_df
        f15_dt = TIMEFRAMES["15min"] if not f15.empty else t_dt
        f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
        mom_df = t_df if live_cent_mode else f15_sorted
        mom_msc = t_cls_msc if live_cent_mode else f15_msc
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z.side, entry, sl, tp, risk, vol,
            momentum_df=mom_df, momentum_close_msc=mom_msc,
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
    apply_antitrap_shield: bool = False,
    use_select_target: bool = True,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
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

    f15 = frames.get("15min", t_df)
    f15_sorted = f15.sort_values("datetime").reset_index(drop=True) if not f15.empty else t_df
    f15_dt = TIMEFRAMES["15min"] if not f15.empty else t_dt
    f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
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
            ext_now = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=s_sub_b)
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

        if flow_id in ("L2", "B2") and liquidity_context.check_news_blackout(symbol, bar_close):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        last_c = c_l
        req_score, guard_note = liquidity_context.get_effective_min_pool_score(symbol, last_c, bar_close)
        if min_pool_score > 0:
            if flow_id in ("L2", "B2"):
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
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, sfp.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            cand_opp_tp=opp_tp, use_select_target=use_select_target, adjust_tp_barriers=True,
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
        mom_df = t_df if live_cent_mode else f15_sorted
        mom_msc = t_cls_msc if live_cent_mode else f15_msc
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=mom_df, momentum_close_msc=mom_msc,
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
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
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

    i0 = max(55, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (london_ny_only and not (7 <= int(bc.hour) < 20)) or _in_rollover(bc):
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
        if mb is None or sb != mb:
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
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=t_df, momentum_close_msc=t_cls_msc,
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
    align_setup: bool = True,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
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

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (london_ny_only and not (7 <= int(bc.hour) < 20)) or _in_rollover(bc):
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
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=t_df, momentum_close_msc=t_cls_msc,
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
                res = merged.sort_values("datetime").drop_duplicates("datetime", keep="last").reset_index(drop=True)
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
            frames[tf] = merged.sort_values("datetime").drop_duplicates("datetime", keep="last").reset_index(drop=True)
        else:
            frames[tf] = ohlc.reset_index(drop=True)


def _load_actual_db_trades(symbol: str, flow_id: str, start_utc: pd.Timestamp) -> list[str]:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    out: list[str] = []

    iso_path: Path | None = None
    if flow_id in ("L2", "B2"):
        iso_path = ROOT / "data" / f"l2_{symbol.lower()}_paper_trading.sqlite3"
    elif flow_id.startswith("B") and flow_id[1:].isdigit() and int(flow_id[1:]) >= 3:
        iso_path = ROOT / "data" / f"btc_{flow_id.lower()}_paper_trading.sqlite3"
    elif flow_id.startswith("L") and flow_id[1:].isdigit() and int(flow_id[1:]) >= 3:
        iso_path = ROOT / "data" / f"{flow_id.lower()}_paper_trading.sqlite3"
    if iso_path and iso_path.exists():
        st_iso = PaperStore(iso_path)
        for p in st_iso.get_open_positions():
            if p.symbol.upper() == symbol.upper() and p.opened_at_msc >= cutoff_ms:
                ts = datetime.fromtimestamp(p.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                out.append(
                    f"[Paper] OPEN {p.side.upper()} @ {p.entry_price} (SL={p.stop_loss}, TP={p.take_profit}, {ts} VN)"
                )
        for t in st_iso.get_history(limit=50):
            if t.position.symbol.upper() == symbol.upper() and (
                t.position.opened_at_msc >= cutoff_ms or t.closed_at_msc >= cutoff_ms
            ):
                t_in = datetime.fromtimestamp(t.position.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                t_out = datetime.fromtimestamp(t.closed_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                sem = classify_close_outcome(
                    t.reason, t.realized_pnl, side=t.position.side, entry_price=t.position.entry_price, stop_loss=t.position.stop_loss
                )
                out.append(
                    f"[Paper] {t_in}->{t_out} VN {t.position.side.upper()} @ {t.position.entry_price} -> {t.exit_price} "
                    f"(SL={t.position.stop_loss}, TP={t.position.take_profit}) [{sem}: {float(t.realized_pnl):+.2f} USC]"
                )

    live_db = ROOT / "data" / "paper_trading.sqlite3"
    if live_db.exists():
        st_live = PaperStore(live_db)
        is_btc_sym = "BTC" in symbol.upper()
        if flow_id == "B1" or (flow_id == "L1" and is_btc_sym):
            expected_origins: set[str | None] = {"auto_b1", "auto_smc", None}
        elif flow_id == "B2" or (flow_id == "L2" and is_btc_sym):
            expected_origins = {"auto_b2", "auto_l2"}
        elif flow_id == "L1":
            expected_origins = {"auto_smc", None}
        else:
            expected_origins = {f"auto_{flow_id.lower()}"}
        for p in st_live.get_open_positions():
            if p.symbol.upper() == symbol.upper() and p.opened_at_msc >= cutoff_ms:
                orig = st_live.get_position_origin(p.position_id)
                if orig in expected_origins:
                    ts = datetime.fromtimestamp(p.opened_at_msc / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                    out.append(
                        f"[Live] OPEN {p.side.upper()} @ {p.entry_price} (SL={p.stop_loss}, TP={p.take_profit}, {ts} VN)"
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
                        t.reason, t.realized_pnl, side=t.position.side, entry_price=t.position.entry_price, stop_loss=t.position.stop_loss
                    )
                    out.append(
                        f"[Live] {t_in}->{t_out} VN {t.position.side.upper()} @ {t.position.entry_price} -> {t.exit_price} "
                        f"(SL={t.position.stop_loss}, TP={t.position.take_profit}) [{sem}: {float(t.realized_pnl):+.2f} USD]"
                    )
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="Backtest True Live-Parity (Tick + Lifecycle) cho 5 mã, XAU (L1, L2, L4..L10) & BTC (B1..B5).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--flows", default="L1,L2,L4,L5,L7,L8,L9,L10,B1,B2,B3,B4,B5")
    parser.add_argument("--since-vn", default=None, help="Mốc bắt đầu giờ VN, vd '2026-12-01 00:00'")
    parser.add_argument("--days", type=float, default=4.0, help="Số ngày lùi lại nếu không truyền --since-vn")
    parser.add_argument("--full", action="store_true", help="Chạy toàn bộ lịch sử OHLCV + Tick dài nhất sẵn có trong kho")
    parser.add_argument("--sync-mt5", action="store_true", help="Kéo nến mới nhất từ MT5 trước khi backtest")
    parser.add_argument("--compare-db", action="store_true", help="In đối chiếu với lệnh thực tế trong SQLite DB")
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
    all_tfs: set[str] = {"1min", "3min", "5min", "9min", "15min", "20min", "45min", "1h", "3h", "4h", "1d"}
    if args.sync_mt5:
        _sync_mt5_frames(store, symbols, all_tfs)

    mode_hdr = "FULL HISTORY" if args.full else f"Từ {start_utc.tz_convert(VN_TZ).strftime('%d/%m/%Y %H:%M')} VN"
    print(f"=== BACKTEST TRUE LIVE-PARITY (TICK + LIFECYCLE) | {mode_hdr} ===")
    grand_trades = 0
    grand_r = 0.0
    grand_tp = grand_trail = grand_be = grand_sl = grand_open = 0
    all_sim_trades: list[SimTrade] = []
    live_state_store = PaperStore(ROOT / "data" / "paper_trading.sqlite3") if (ROOT / "data" / "paper_trading.sqlite3").exists() else None

    for sym in symbols:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        auto_st = live_state_store.get_auto_state(sym) if live_state_store is not None else None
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
                frames[tf] = m_df.sort_values("datetime").drop_duplicates("datetime", keep="last").reset_index(drop=True)
            elif not df_main.empty:
                frames[tf] = df_main
            else:
                frames[tf] = df_tune
        stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        _merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "45min", "1h", "3h", "4h"})
        news_wins = _precompute_news_windows_msc(sym)
        tk_tag = f"ticks={len(stream.tick_msc):,}" if len(stream.tick_msc) else "sub-bars"
        print(f"\n--- {sym} ({tk_tag}) ---", flush=True)

        def _report_flow(fid: str, desc: str, trs: list[SimTrade]) -> None:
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
            if args.compare_db:
                for row in _load_actual_db_trades(sym, fid, start_utc):
                    print(f"      DB      : {row}", flush=True)

        is_btc_sym = "BTC" in sym.upper()
        want_slot1 = (("B1" in wanted_flows) or ("L1" in wanted_flows)) if is_btc_sym else ("L1" in wanted_flows)
        want_slot2 = (("B2" in wanted_flows) or ("L2" in wanted_flows)) if is_btc_sym else ("L2" in wanted_flows)
        slot1_id = "B1" if is_btc_sym else "L1"
        slot2_id = "B2" if is_btc_sym else "L2"

        if want_slot1 and prof.enable_luong_1:
            l1_poi = "ob_only" if prof.l1_ob_only else "ob_and_fvg"
            l1_trig = (auto_st.trigger_tf if (auto_st and auto_st.timeframe_preset != "custom") else None) or prof.trigger_tf
            l1_setup = (auto_st.setup_tf if (auto_st and auto_st.timeframe_preset != "custom") else None) or prof.setup_tf
            l1_macro = (auto_st.macro_tf if (auto_st and auto_st.timeframe_preset != "custom") else None) or prof.macro_tf
            if auto_st and auto_st.trigger_tf:
                l1_trig, l1_setup, l1_macro = auto_st.trigger_tf, auto_st.setup_tf, auto_st.macro_tf
            l1_disp = float(auto_st.displacement_mult) if auto_st else prof.default_displacement_mult
            l1_buf = float(auto_st.buffer_atr_mult) if auto_st else prof.default_buffer_atr_mult
            l1_sw = int(auto_st.swing_left) if auto_st else prof.default_swing_left
            l1_rr = float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
            for _tf in (l1_trig, l1_setup, l1_macro, "15min"):
                _ensure_tf_frame(frames, _tf)
            l1_sl_tp_ov = {
                "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
                "sl_min_dist": getattr(prof, "l1_sl_min_dist", None),
                "sl_max_dist": getattr(prof, "l1_sl_max_dist", None),
                "max_sl_atr": getattr(prof, "l1_max_sl_atr", None),
                "max_sl_chase_atr": getattr(prof, "l1_max_sl_chase_atr", None),
                "tp_floor_override": getattr(prof, "l1_tp_floor", None),
                "tp_ceiling_override": getattr(prof, "l1_tp_ceiling", None),
            }
            t1 = backtest_l1_v2_flow(
                sym, l1_trig, l1_setup, l1_macro, frames, stream, news_wins, start_utc,
                ob_only=prof.l1_ob_only, swing_left=l1_sw, disp_mult=l1_disp,
                buf_mult=l1_buf, primary_rr=l1_rr, align_setup=bool(getattr(prof, "l1_align_setup", False)),
                live_cent_mode=True, sl_tp_overrides=l1_sl_tp_ov,
            )
            for _x in t1:
                _x.flow_id = slot1_id
            _report_flow(slot1_id, f"{l1_poi} ({l1_trig}/{l1_setup}/{l1_macro})", t1)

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
            l2_min_sc = float(auto_st.l2_min_pool_score or 0.0) if (auto_st and auto_st.l2_min_pool_score is not None) else float(prof.l2_default_min_pool_score or 0.0)
            l2_cnt = bool(auto_st.l2_allow_counter_setup) if (auto_st and auto_st.l2_allow_counter_setup is not None) else prof.allow_l2_counter_setup
            l2_is_live = bool(getattr(prof, "l2_live_mode", False))
            l2_sl_tp_ov = {
                "buffer_cap_atr": getattr(prof, "l2_buffer_cap_atr", None),
                "sl_min_dist": getattr(prof, "l2_sl_min_dist", None),
                "sl_max_dist": getattr(prof, "l2_sl_max_dist", None),
                "max_sl_atr": getattr(prof, "l2_max_sl_atr", None),
                "max_sl_chase_atr": getattr(prof, "l2_max_sl_chase_atr", None),
                "tp_floor_override": getattr(prof, "l2_tp_floor", None),
                "tp_ceiling_override": getattr(prof, "l2_tp_ceiling", None),
            }
            for _tf in (l2_trig, l2_setup, l2_macro, "15min"):
                _ensure_tf_frame(frames, _tf)
            t2 = backtest_sfp_flow(
                sym, slot2_id, l2_trig, l2_setup, l2_macro, frames, stream, news_wins, start_utc,
                swing_left=l2_sw, min_pen=l2_min_pen, max_pen=l2_max_pen,
                min_wick=l2_wick, eqh_tol=l2_eqh, buf_mult=l2_buf, primary_rr=l2_rr,
                allow_counter_setup=l2_cnt, min_pool_score=l2_min_sc,
                exclude_htf_swing=bool(getattr(prof, "l2_exclude_htf_swing", False)),
                apply_antitrap_shield=l2_is_live, use_select_target=True, live_cent_mode=l2_is_live,
                sl_tp_overrides=l2_sl_tp_ov,
            )
            _report_flow(slot2_id, f"sfp_sweep ({l2_trig}/{l2_setup}/{l2_macro})", t2)

        for cfg in exp_configs:
            if cfg.flow_id not in wanted_flows or cfg.symbol.upper() != sym.upper() or not cfg.enabled:
                continue
            for _tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
                _ensure_tf_frame(frames, _tf)
            cfg_sl_tp_ov = {
                "buffer_cap_atr": cfg.buffer_cap_atr,
                "sl_min_dist": cfg.sl_min_dist,
                "sl_max_dist": cfg.sl_max_dist,
                "max_sl_atr": cfg.max_sl_atr,
                "max_sl_chase_atr": cfg.max_sl_chase_atr,
                "tp_floor_override": cfg.tp_floor,
                "tp_ceiling_override": cfg.tp_ceiling,
            }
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
                    apply_antitrap_shield=False, use_select_target=False, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                )
            elif cfg.poi_kind == "ema_pullback":
                tx = backtest_ema_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                )
            elif cfg.poi_kind == "range_breakout":
                tx = backtest_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, london_ny_only=cfg.london_ny_only,
                    align_setup=cfg.align_setup_bias, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                )
            else:
                tx = backtest_experimental_poi_flow(
                    sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                    disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr, zone_ttl_bars=cfg.zone_ttl_bars,
                    retest_win=cfg.retest_window_bars, london_ny_only=cfg.london_ny_only,
                    align_setup=cfg.align_setup_bias, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                )
            _report_flow(cfg.flow_id, f"{cfg.poi_kind} ({cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf})", tx)

    print(
        f"\n=== TỔNG CỘNG (cộng từng flow độc lập, KHÔNG qua cổng danh mục; xem PORTFOLIO REPLAY bên dưới để có kết quả danh mục): {grand_trades} lệnh "
        f"({grand_tp} TP | {grand_trail} TRAIL | {grand_be} BE | {grand_sl} SL | {grand_open} OPEN) | Net = {grand_r:+.2f}R ==="
    )
    if all_sim_trades:
        print(format_replay_report(replay_portfolio(all_sim_trades)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

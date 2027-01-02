from __future__ import annotations

import json
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

from app.experimental_flows import TIMEFRAMES
from app.indicators import atr, ema
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from app.smc_strategy import (
    SMCZone,
    confirmed_swings,
    determine_structure_bias,
    find_fvgs,
    find_liquidity_pools,
    find_order_blocks,
    find_unbroken_order_blocks,
)
from app.vector_core import (
    compute_vector_metrics,
    lifecycle_mfe_floor as _vc_lifecycle_mfe_floor,
    load_merged_symbol_frames as _vc_load_merged_symbol_frames,
)
from app.vector_core.event_jump import _compute_single_path_excursion as _vc_compute_single_path_excursion

from .roster_ssot import DEFAULT_WORKSPACE_ROOT, get_flows_roster_ssot, resolve_root_dir

if str(DEFAULT_WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(DEFAULT_WORKSPACE_ROOT))
if str(DEFAULT_WORKSPACE_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(DEFAULT_WORKSPACE_ROOT / "scripts"))

from scripts.backtest_live_parity import SymbolPriceStream, _ensure_tf_frame

BASE_LOAD_TIMEFRAMES: tuple[str, ...] = (
    "1min",
    "3min",
    "5min",
    "9min",
    "15min",
    "20min",
    "30min",
    "45min",
    "1h",
    "2h",
    "3h",
    "4h",
    "1d",
)


def _compute_subset_metrics(df: pd.DataFrame) -> dict[str, Any]:
    if df.empty:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "max_dd_r": 0.0,
        }
    ordered = df.sort_values("entry_utc", kind="mergesort").reset_index(drop=True)
    m = compute_vector_metrics(
        ordered["r_mult"].to_numpy(dtype=np.float64),
        ordered["outcome"].tolist(),
    )
    return {
        "n": int(m["n"]),
        "net_r": float(m["net_r"]),
        "pf": float(m["pf"]),
        "wr_pct": float(m["wr_pct"]),
        "max_dd_r": float(m["max_dd_r"]),
    }


SCALP_TRIGGER_TIMEFRAMES: frozenset[str] = frozenset({"1min", "3min", "5min", "9min"})
DEFAULT_MIN_SCALP_TICK_COVERAGE_PCT = 50.0
DEFAULT_MIN_SCALP_TICK_TRADES = 5


def evaluate_graduation_gates(
    manifest_path: Path,
    *,
    root_dir: Path | None = None,
    min_trades: int = 15,
    min_pf: float = 1.30,
    max_dd_r: float = 6.5,
    min_scalp_tick_coverage_pct: float = DEFAULT_MIN_SCALP_TICK_COVERAGE_PCT,
    min_scalp_tick_trades: int = DEFAULT_MIN_SCALP_TICK_TRADES,
) -> dict[str, Any]:
    if isinstance(min_trades, bool) or int(min_trades) < 1:
        raise ValueError("min_trades must be an integer >= 1.")
    if isinstance(min_pf, bool) or not math.isfinite(float(min_pf)) or float(min_pf) < 0.0:
        raise ValueError("min_pf must be a finite number >= 0.")
    if isinstance(max_dd_r, bool) or not math.isfinite(float(max_dd_r)) or float(max_dd_r) < 0.0:
        raise ValueError("max_dd_r must be a finite number >= 0.")
    manifest_p = Path(manifest_path).resolve()
    if not manifest_p.exists():
        raise FileNotFoundError(f"Manifest not found: {manifest_p}")

    payload = json.loads(manifest_p.read_text(encoding="utf-8"))
    raw_trades = payload.get("trades") or []
    base_root = resolve_root_dir(root_dir)
    roster = get_flows_roster_ssot(root_dir=base_root)

    if raw_trades:
        df = pd.DataFrame(raw_trades)
        df["outcome_up"] = df["outcome"].astype(str).str.strip().str.upper()
        closed_df = df[df["outcome_up"] != "OPEN"].copy().reset_index(drop=True)
    else:
        closed_df = pd.DataFrame()

    mid_ts: pd.Timestamp | None = None
    if not closed_df.empty:
        closed_df["flow_id_up"] = closed_df["flow_id"].astype(str).str.strip().str.upper()
        closed_df["entry_utc"] = pd.to_datetime(closed_df["entry_utc"], format="ISO8601", utc=True)
        closed_df["r_mult"] = pd.to_numeric(closed_df["r_mult"], errors="coerce").astype(float)
        if not bool(np.isfinite(closed_df["r_mult"].to_numpy(dtype=np.float64)).all()):
            raise ValueError(f"Manifest contains non-finite r_mult in closed trades: {manifest_p}")
        if "tick_exact" in closed_df.columns:
            closed_df["tick_exact_bool"] = closed_df["tick_exact"].fillna(False).astype(bool)
        else:
            closed_df["tick_exact_bool"] = False
        closed_df = closed_df.sort_values("entry_utc", kind="mergesort").reset_index(drop=True)
        min_ts = closed_df["entry_utc"].min()
        max_ts = closed_df["entry_utc"].max()
        mid_ts = min_ts + (max_ts - min_ts) / 2

    flows_report: dict[str, dict[str, Any]] = {}
    summary: dict[str, list[str]] = {
        "PROMOTE_TO_LIVE": [],
        "KEEP_LIVE": [],
        "DEMOTE_TO_PAPER": [],
        "KEEP_PAPER": [],
    }

    for fid, flow_info in roster["flows"].items():
        cur_mode = str(flow_info["requested_mode"]).upper()
        if not closed_df.empty:
            sub = closed_df[closed_df["flow_id_up"] == fid].reset_index(drop=True)
        else:
            sub = pd.DataFrame()

        m_all = _compute_subset_metrics(sub)
        flow_sl_drift = compute_rolling_sl_drift(
            sub,
            time_key="entry_utc",
            outcome_key="outcome_up",
            include_daily_series=False,
        )
        if not sub.empty and mid_ts is not None:
            h1_net_r = round(float(sub.loc[sub["entry_utc"] < mid_ts, "r_mult"].sum()), 2)
            h2_net_r = round(float(sub.loc[sub["entry_utc"] >= mid_ts, "r_mult"].sum()), 2)
            tick_sub = sub[sub["tick_exact_bool"]].reset_index(drop=True)
        else:
            h1_net_r = 0.0
            h2_net_r = 0.0
            tick_sub = pd.DataFrame()

        m_tick = _compute_subset_metrics(tick_sub)
        n = int(m_all["n"])
        net_r = float(m_all["net_r"])
        pf = float(m_all["pf"])
        wr_pct = float(m_all["wr_pct"])
        mdd_r = float(m_all["max_dd_r"])
        tick_n = int(m_tick["n"])
        tick_net_r = float(m_tick["net_r"])
        tick_pf = float(m_tick["pf"])
        trigger_tf = str((flow_info.get("timeframes") or {}).get("trigger_tf") or "").strip().lower()
        is_scalp_tf = trigger_tf in SCALP_TRIGGER_TIMEFRAMES
        tick_coverage_pct = round((tick_n / n) * 100.0, 1) if n > 0 else 0.0

        reasons: list[str] = []
        ok_n = n >= int(min_trades)
        ok_pf = pf >= float(min_pf)
        ok_net = net_r > 0.0
        ok_dd = mdd_r <= float(max_dd_r)
        ok_tick = (tick_n < 3) or (tick_net_r >= 0.0)
        ok_tick_coverage = True
        low_tick_coverage_warning = False
        if is_scalp_tf and n > 0:
            ok_tick_coverage = (
                tick_coverage_pct >= float(min_scalp_tick_coverage_pct)
                and tick_n >= int(min_scalp_tick_trades)
            )
            low_tick_coverage_warning = not ok_tick_coverage
        is_creeping_sl = bool(flow_sl_drift.get("alert"))
        ok_sl_drift = not is_creeping_sl
        meets_live = ok_n and ok_pf and ok_net and ok_dd and ok_tick and ok_tick_coverage and ok_sl_drift
        creeping_sl_warning = False

        reasons.append(f"n={n} ({'>=' if ok_n else '<'} {int(min_trades)})")
        reasons.append(f"pf={pf:.2f} ({'>=' if ok_pf else '<'} {float(min_pf):.2f})")
        reasons.append(f"net_r={net_r:+.2f}R ({'> 0' if ok_net else '<= 0'})")
        reasons.append(f"max_dd_r={mdd_r:.2f}R ({'<=' if ok_dd else '>'} {float(max_dd_r):.2f}R)")
        if tick_n >= 3:
            reasons.append(f"tick_net_r={tick_net_r:+.2f}R on tick_n={tick_n} ({'>= 0' if ok_tick else '< 0'})")
        else:
            reasons.append(f"tick_n={tick_n} (< 3, tick gate neutral)")
        if is_scalp_tf and n > 0:
            reasons.append(
                f"scalp_tick_coverage={tick_coverage_pct:.1f}% ({tick_n}/{n}, "
                f"req>={float(min_scalp_tick_coverage_pct):.0f}% & >={int(min_scalp_tick_trades)} ticks -> "
                f"{'PASS' if ok_tick_coverage else 'FAIL'})"
            )
        reasons.append(
            f"sl_drift={flow_sl_drift['drift_status']} "
            f"(prior={flow_sl_drift['prior_sl_pct']:.1f}%->tail={flow_sl_drift['tail_sl_pct']:.1f}%, "
            f"slope={flow_sl_drift['daily_sl_slope_pct_per_day']:+.2f}%/d)"
        )

        if cur_mode == "PAPER":
            if is_creeping_sl:
                reasons.append("promotion_blocked: CREEPING_SL_ALERT active at window tail")
            if low_tick_coverage_warning:
                reasons.append(
                    f"promotion_blocked: low Tick-Exact coverage on scalp TF {trigger_tf} "
                    f"({tick_coverage_pct:.1f}%, {tick_n}/{n})"
                )
            rec = "PROMOTE_TO_LIVE" if meets_live else "KEEP_PAPER"
        else:
            demote_reasons: list[str] = []
            if net_r <= 0.0:
                demote_reasons.append(f"demote_trigger: net_r={net_r:+.2f}R <= 0")
            if pf < 1.20:
                demote_reasons.append(f"demote_trigger: pf={pf:.2f} < 1.20")
            if n < 10:
                demote_reasons.append(f"demote_trigger: n={n} < 10")
            if tick_n >= 4 and tick_net_r < -0.5:
                demote_reasons.append(f"demote_trigger: tick_n={tick_n} and tick_net_r={tick_net_r:+.2f}R < -0.5R")
            if mdd_r > float(max_dd_r):
                demote_reasons.append(f"demote_trigger: max_dd_r={mdd_r:.2f}R > {float(max_dd_r):.2f}R")
            if is_creeping_sl and (h2_net_r <= 0.0 or pf < float(min_pf)):
                demote_reasons.append(
                    f"demote_trigger: CREEPING_SL_ALERT with h2_net_r={h2_net_r:+.2f}R, pf={pf:.2f}"
                )
            if demote_reasons:
                reasons.extend(demote_reasons)
                rec = "DEMOTE_TO_PAPER"
            else:
                if is_creeping_sl:
                    creeping_sl_warning = True
                    reasons.append(
                        f"live_warning: CREEPING_SL_ALERT active despite positive H2 ({h2_net_r:+.2f}R) — inspect X-Ray"
                    )
                if low_tick_coverage_warning:
                    reasons.append(
                        f"live_warning: low Tick-Exact coverage on scalp TF {trigger_tf} ({tick_coverage_pct:.1f}%, {tick_n}/{n})"
                    )
                rec = "KEEP_LIVE"

        flow_sl_drift_with_badge = dict(flow_sl_drift)
        flow_sl_drift_with_badge["badge"] = format_sl_drift_badge(flow_sl_drift)
        summary[rec].append(fid)
        flows_report[fid] = {
            "flow_id": fid,
            "symbol": flow_info["symbol"],
            "enabled": flow_info["enabled"],
            "current_mode": cur_mode,
            "trigger_tf": trigger_tf,
            "is_scalp_tf": is_scalp_tf,
            "n": n,
            "net_r": net_r,
            "pf": pf,
            "wr_pct": wr_pct,
            "max_dd_r": mdd_r,
            "h1_net_r": h1_net_r,
            "h2_net_r": h2_net_r,
            "tick_n": tick_n,
            "tick_coverage_pct": tick_coverage_pct,
            "tick_net_r": tick_net_r,
            "tick_pf": tick_pf,
            "ok_tick_coverage": ok_tick_coverage,
            "low_tick_coverage_warning": low_tick_coverage_warning,
            "sl_drift": flow_sl_drift_with_badge,
            "creeping_sl_warning": creeping_sl_warning,
            "meets_live_standard": meets_live,
            "recommendation": rec,
            "reasons": reasons,
        }

    creeping_sl_alerts = [fid for fid, r in flows_report.items() if bool(r["sl_drift"].get("alert"))]
    low_tick_coverage_flows = [fid for fid, r in flows_report.items() if bool(r.get("low_tick_coverage_warning"))]
    return {
        "manifest_path": str(manifest_p),
        "start_utc": payload.get("start_utc"),
        "mid_utc": mid_ts.isoformat() if mid_ts is not None else None,
        "criteria": {
            "min_trades": int(min_trades),
            "min_pf": float(min_pf),
            "max_dd_r": float(max_dd_r),
            "min_scalp_tick_coverage_pct": float(min_scalp_tick_coverage_pct),
            "min_scalp_tick_trades": int(min_scalp_tick_trades),
        },
        "creeping_sl_alerts": creeping_sl_alerts,
        "low_tick_coverage_flows": low_tick_coverage_flows,
        "summary": summary,
        "flows": flows_report,
    }


def resolve_main_ohlcv_dir(base_root: Path) -> Path:
    primary = base_root / "data" / "ohlcv"
    legacy = base_root / "data" / "parquet_ohlcv"
    if primary.exists() and any(primary.rglob("*.parquet")):
        return primary
    if legacy.exists() and any(legacy.rglob("*.parquet")):
        return legacy
    if primary.exists():
        return primary
    if legacy.exists():
        return legacy
    return primary


def _load_symbol_frames_and_streams(
    symbols: list[str],
    extra_tfs: set[str],
    start_utc: pd.Timestamp,
    base_root: Path,
) -> tuple[dict[str, dict[str, pd.DataFrame]], dict[str, SymbolPriceStream]]:
    main_ohlcv_dir = resolve_main_ohlcv_dir(base_root)
    tune_ohlcv_dir = base_root / "data" / "tuning" / "ohlcv"
    parquet_ticks_dir = base_root / "data" / "parquet_ticks"
    wanted_tfs = sorted(set(BASE_LOAD_TIMEFRAMES) | {tf for tf in extra_tfs if tf in TIMEFRAMES})

    frames_by_sym: dict[str, dict[str, pd.DataFrame]] = {}
    streams_by_sym: dict[str, SymbolPriceStream] = {}

    for sym in sorted({str(s).strip() for s in symbols if str(s).strip()}):
        sym_frames = _vc_load_merged_symbol_frames(
            sym,
            wanted_tfs,
            main_ohlcv_dir=main_ohlcv_dir,
            tuning_ohlcv_dir=tune_ohlcv_dir,
        )
        for tf in extra_tfs:
            if tf in TIMEFRAMES:
                _ensure_tf_frame(sym_frames, tf)
        frames_by_sym[sym] = sym_frames
        streams_by_sym[sym] = SymbolPriceStream(sym, sym_frames, start_utc, parquet_ticks_dir)

    return frames_by_sym, streams_by_sym


def _lifecycle_mfe_floor(note: str, r_mult: float, tp_rr: float) -> float:
    return _vc_lifecycle_mfe_floor(note, r_mult, tp_rr)


def _compute_trade_excursion(
    row: dict[str, Any],
    stream: SymbolPriceStream | None,
) -> dict[str, Any]:
    side = str(row.get("side") or "").lower()
    entry = float(row["entry"])
    sl = float(row["sl"])
    tp = float(row.get("tp", entry))
    risk = max(float(row.get("risk") or abs(entry - sl)), 1e-9)
    r_mult = float(row.get("r_mult", 0.0))
    lc_raw = str(row.get("lifecycle_note") or "")
    outcome = str(row.get("outcome") or "").upper()
    entry_ts: pd.Timestamp = row["entry_utc"]
    exit_raw = row.get("exit_utc")
    exit_ts: pd.Timestamp = exit_raw if isinstance(exit_raw, pd.Timestamp) and pd.notna(exit_raw) else entry_ts
    en_msc = int(entry_ts.timestamp() * 1000)
    ex_msc = max(en_msc, int(exit_ts.timestamp() * 1000))
    return _vc_compute_single_path_excursion(
        en_msc=en_msc,
        ex_msc=ex_msc,
        is_buy=(side == "buy"),
        entry=entry,
        sl=sl,
        tp=tp,
        risk=risk,
        r_mult=r_mult,
        outcome=outcome,
        lifecycle_note=lc_raw,
        stream=stream,
    )


def _slice_closed_bars_no_lookahead(
    frame: pd.DataFrame,
    tf: str,
    entry_utc: pd.Timestamp,
) -> pd.DataFrame:
    if frame is None or frame.empty or tf not in TIMEFRAMES:
        return pd.DataFrame()
    tf_delta = TIMEFRAMES[tf]
    dt_utc = pd.to_datetime(frame["datetime"], format="ISO8601", utc=True)
    mask = (dt_utc + tf_delta) <= entry_utc
    if not mask.any():
        return pd.DataFrame()
    out = frame.loc[mask].copy()
    out["datetime"] = dt_utc.loc[mask]
    return out.sort_values("datetime", kind="mergesort").reset_index(drop=True)


def _serialize_bars(frame: pd.DataFrame, tf: str, max_bars: int) -> list[dict[str, Any]]:
    if frame.empty or tf not in TIMEFRAMES:
        return []
    tf_delta = TIMEFRAMES[tf]
    tail = frame.tail(max_bars)
    bars: list[dict[str, Any]] = []
    for row in tail.itertuples(index=False):
        raw_open_ts = pd.Timestamp(row.datetime)
        open_ts = raw_open_ts.tz_localize("UTC") if raw_open_ts.tzinfo is None else raw_open_ts.tz_convert("UTC")
        close_ts = open_ts + tf_delta
        bars.append(
            {
                "datetime": open_ts.isoformat(),
                "open_utc": open_ts.isoformat(),
                "close_utc": close_ts.isoformat(),
                "open": float(row.open),
                "high": float(row.high),
                "low": float(row.low),
                "close": float(row.close),
                "volume": float(getattr(row, "volume", 0.0) or 0.0),
            }
        )
    return bars


def _ema21_distance_in_atr(causal_df: pd.DataFrame, entry: float) -> float | None:
    if causal_df.empty or len(causal_df) < 2:
        return None
    closes = causal_df["close"].astype(float)
    e21 = float(ema(closes, 21).iloc[-1])
    cur_atr = float(atr(causal_df, 14).iloc[-1])
    if not math.isfinite(e21) or not math.isfinite(cur_atr) or cur_atr <= 1e-12:
        return None
    return round((entry - e21) / cur_atr, 3)


def _find_alive_opposing_order_blocks(
    causal_df: pd.DataFrame,
    *,
    timeframe: str,
    trade_side: str,
    entry: float,
    risk: float,
    swing_left: int,
) -> list[dict[str, Any]]:
    if causal_df.empty or risk <= 1e-12:
        return []
    opp_side = "sell" if trade_side == "buy" else "buy"
    sub = causal_df.tail(160).reset_index(drop=True)
    zones: list[SMCZone] = find_order_blocks(sub, side=opp_side, left=max(1, int(swing_left)))
    if not zones:
        return []

    dts = pd.to_datetime(sub["datetime"], utc=True)
    closes = sub["close"].astype(float)
    candidates: list[dict[str, Any]] = []

    for z in zones:
        formed_utc = pd.Timestamp(z.formed_at)
        if formed_utc.tzinfo is None:
            formed_utc = formed_utc.tz_localize("UTC")
        else:
            formed_utc = formed_utc.tz_convert("UTC")
        after_closes = closes[dts > formed_utc]
        if opp_side == "sell":
            if not after_closes.empty and float(after_closes.max()) > float(z.upper):
                continue
            if float(z.upper) < entry:
                continue
            dist_px = max(0.0, float(z.lower) - entry)
        else:
            if not after_closes.empty and float(after_closes.min()) < float(z.lower):
                continue
            if float(z.lower) > entry:
                continue
            dist_px = max(0.0, entry - float(z.upper))

        candidates.append(
            {
                "timeframe": timeframe,
                "side": opp_side,
                "lower": float(z.lower),
                "upper": float(z.upper),
                "formed_at_utc": formed_utc.isoformat(),
                "distance_r": round(dist_px / risk, 3),
            }
        )

    candidates.sort(key=lambda item: (item["distance_r"], item["formed_at_utc"]))
    return candidates[:3]


ANTI_HUNT_FLAG_WEIGHTS: dict[str, int] = {
    "UNSWEPT_LIQUIDITY_MAGNET_AT_SL": 30,
    "SL_INSIDE_SAME_SIDE_HTF_POI_BELLY": 25,
    "MID_AIR_CLAMPED_SL": 25,
    "PRE_SWEEP_COLD_ENTRY": 15,
    "UNFAVORABLE_DEALING_RANGE_CHASE": 10,
}

ANTI_HUNT_REMEDIATION_MAP: dict[str, str] = {
    "UNSWEPT_LIQUIDITY_MAGNET_AT_SL": (
        "Dời Entry chờ quét cạn mỏ thanh khoản sát SL (hoặc bật require_sweep_confirm / allow_double_sweep); "
        "cấm chỉ nới rộng SL thụ động làm phình 1R gây trễ BE +1.2R."
    ),
    "SL_INSIDE_SAME_SIDE_HTF_POI_BELLY": (
        "SL đang nằm giữa bụng 50% POI hoặc trên POI khung lớn chưa khai thác; "
        "chờ giá chiết khấu sâu về OTE 62%-79% của khối POI thật rồi mới vào để giữ 1R gọn."
    ),
    "MID_AIR_CLAMPED_SL": (
        "SL bị cắt trần sl_max_dist treo lơ lửng trên cực trị cấu trúc; "
        "lọc bỏ lệnh đuổi giá xa điểm Invalidation hoặc chờ nhịp hồi FVG/CE thay vì vào Market đỉnh nến."
    ),
    "PRE_SWEEP_COLD_ENTRY": (
        "Vào lệnh lạnh khi chưa có râu quét thanh khoản (Pre-Sweep Inducement); "
        "yêu cầu nến quét đáy/đỉnh mồi rồi đóng rút chân trước khi kích hoạt MSS."
    ),
    "UNFAVORABLE_DEALING_RANGE_CHASE": (
        "Mua ở miền Premium (>58%) hoặc Bán ở miền Discount (<42%); "
        "ưu tiên đón lệnh trong miền chiết khấu thuận lợi của Dealing Range."
    ),
}


def _safe_positive_atr(frame: pd.DataFrame, period: int = 14) -> float:
    if frame is None or frame.empty:
        return 0.0
    if len(frame) >= 2:
        s = atr(frame, period)
        if not s.empty and pd.notna(s.iloc[-1]):
            val = float(s.iloc[-1])
            if math.isfinite(val) and val > 1e-12:
                return val
    rng = (frame["high"].astype(float) - frame["low"].astype(float)).abs()
    med = float(rng.median()) if not rng.empty else 0.0
    return med if (math.isfinite(med) and med > 1e-12) else 0.0


def _collect_unswept_magnets_near_sl(
    *,
    causal_trig: pd.DataFrame,
    causal_setup: pd.DataFrame,
    causal_macro: pd.DataFrame,
    trade_side: str,
    entry: float,
    sl: float,
    risk: float,
    trig_atr: float,
    swing_left: int,
) -> list[dict[str, Any]]:
    magnet_reach = max(0.85 * risk, 0.75 * trig_atr)
    sweep_eps = 0.02 * trig_atr
    sw_left = max(1, int(swing_left))

    trig_dts = pd.to_datetime(causal_trig["datetime"], utc=True)
    trig_lows = causal_trig["low"].to_numpy(dtype=float)
    trig_highs = causal_trig["high"].to_numpy(dtype=float)
    trig_delta = (
        trig_dts.iloc[-1] - trig_dts.iloc[-2]
        if len(trig_dts) >= 2
        else pd.Timedelta(minutes=5)
    )
    if trig_delta <= pd.Timedelta(0):
        trig_delta = pd.Timedelta(minutes=5)

    def _in_danger_zone(px: float) -> bool:
        if not math.isfinite(px):
            return False
        inner_pad = 0.20 * risk
        if trade_side == "buy":
            upper_lim = min(entry - 1e-9, sl + inner_pad)
            return (sl - magnet_reach) <= px <= upper_lim
        lower_lim = max(entry + 1e-9, sl - inner_pad)
        return lower_lim <= px <= (sl + magnet_reach)

    def _is_unswept_after(px: float, formed_utc: pd.Timestamp | None) -> bool:
        if formed_utc is not None:
            f_ts = pd.Timestamp(formed_utc)
            f_ts = f_ts.tz_localize("UTC") if f_ts.tzinfo is None else f_ts.tz_convert("UTC")
            mask = trig_dts > f_ts
        else:
            mask = pd.Series(True, index=causal_trig.index)
        if not bool(mask.any()):
            return True
        idx_arr = mask.to_numpy()
        if trade_side == "buy":
            return not bool((trig_lows[idx_arr] < (px - sweep_eps)).any())
        return not bool((trig_highs[idx_arr] > (px + sweep_eps)).any())

    raw_candidates: list[tuple[float, str, pd.Timestamp | None]] = []
    if len(causal_trig) >= 10:
        t_sub = causal_trig.tail(140).reset_index(drop=True)
        s_sub = causal_setup.tail(120).reset_index(drop=True) if not causal_setup.empty else None
        m_sub = causal_macro.tail(80).reset_index(drop=True) if not causal_macro.empty else None
        for pool in find_liquidity_pools(t_sub, s_sub, m_sub, swing_left=sw_left):
            if str(pool.side).lower() != trade_side:
                continue
            p_px = float(pool.price)
            if _in_danger_zone(p_px):
                raw_candidates.append((p_px, str(pool.name or pool.kind), pool.formed_at))

    want_sw_kind = "low" if trade_side == "buy" else "high"
    for lbl, frame_sw in (("setup", causal_setup.tail(120)), ("trigger", causal_trig.tail(80))):
        if frame_sw.empty or len(frame_sw) < (2 * sw_left + 1):
            continue
        f_sub = frame_sw.reset_index(drop=True)
        f_dts = pd.to_datetime(f_sub["datetime"], utc=True)
        f_lows = f_sub["low"].to_numpy(dtype=float)
        f_highs = f_sub["high"].to_numpy(dtype=float)
        for sw in confirmed_swings(f_sub, left=sw_left, right=sw_left):
            if sw.kind != want_sw_kind:
                continue
            s_px = float(sw.price)
            if not _in_danger_zone(s_px):
                continue
            after_slice = slice(sw.index + 1, len(f_sub))
            if trade_side == "buy":
                if len(f_lows[after_slice]) > 0 and bool((f_lows[after_slice] < (s_px - sweep_eps)).any()):
                    continue
            else:
                if len(f_highs[after_slice]) > 0 and bool((f_highs[after_slice] > (s_px + sweep_eps)).any()):
                    continue
            sw_ts = pd.Timestamp(f_dts.iloc[sw.index])
            raw_candidates.append((s_px, f"{lbl}_unswept_swing_{want_sw_kind}", sw_ts))

    dedup_tol = max(0.05 * trig_atr, 1e-9)
    magnets: list[dict[str, Any]] = []
    for px, label, f_ts in raw_candidates:
        if not _is_unswept_after(px, f_ts):
            continue
        if any(abs(px - item["price"]) <= dedup_tol for item in magnets):
            continue
        signed_beyond_sl = (sl - px) if trade_side == "buy" else (px - sl)
        magnets.append(
            {
                "price": round(px, 6),
                "label": label,
                "beyond_sl_r": round(signed_beyond_sl / risk, 3),
                "position_vs_sl": "beyond_sl" if signed_beyond_sl >= 0.0 else "between_entry_and_sl",
            }
        )

    magnets.sort(key=lambda item: (abs(float(item["beyond_sl_r"])), str(item["label"])))
    return magnets[:4]


def _collect_same_side_poi_belly_traps(
    *,
    causal_setup: pd.DataFrame,
    causal_macro: pd.DataFrame,
    setup_tf: str,
    macro_tf: str,
    entry_utc: pd.Timestamp,
    trade_side: str,
    sl: float,
    risk: float,
    swing_left: int,
) -> list[dict[str, Any]]:
    sw_left = max(1, int(swing_left))
    traps: list[dict[str, Any]] = []

    for tf_name, frame_htf, max_bars in ((setup_tf, causal_setup, 90), (macro_tf, causal_macro, 60)):
        if frame_htf.empty or tf_name not in TIMEFRAMES or len(frame_htf) < (2 * sw_left + 3):
            continue
        tf_delta = TIMEFRAMES[tf_name]
        sub = frame_htf.tail(max_bars).reset_index(drop=True)
        dts = pd.to_datetime(sub["datetime"], utc=True)
        closes = sub["close"].to_numpy(dtype=float)
        lows = sub["low"].to_numpy(dtype=float)
        highs = sub["high"].to_numpy(dtype=float)

        zones: list[SMCZone] = []
        zones.extend(find_unbroken_order_blocks(sub, side=trade_side, left=sw_left))
        zones.extend(find_fvgs(sub, side=trade_side))

        for z in zones:
            conf_utc = pd.to_datetime(z.effective_confirmed_at, utc=True) + tf_delta
            if conf_utc > entry_utc:
                continue
            z_lo = float(z.lower)
            z_hi = float(z.upper)
            z_w = z_hi - z_lo
            if not (math.isfinite(z_lo) and math.isfinite(z_hi)) or z_w <= 1e-12:
                continue
            after_mask = (dts + tf_delta) > conf_utc
            if bool(after_mask.any()):
                idx_after = after_mask.to_numpy()
                if trade_side == "buy" and bool((closes[idx_after] < z_lo).any()):
                    continue
                if trade_side == "sell" and bool((closes[idx_after] > z_hi).any()):
                    continue
            else:
                idx_after = None

            ce_mid = 0.5 * (z_lo + z_hi)
            if trade_side == "buy":
                inside_belly = (z_lo + 0.05 * z_w) < sl < z_hi
                deeper_unmit = (sl - 1.25 * risk) <= z_hi <= (sl + 1e-9)
                if deeper_unmit and idx_after is not None and bool((lows[idx_after] <= ce_mid).any()):
                    deeper_unmit = False
            else:
                inside_belly = z_lo < sl < (z_hi - 0.05 * z_w)
                deeper_unmit = (sl - 1e-9) <= z_lo <= (sl + 1.25 * risk)
                if deeper_unmit and idx_after is not None and bool((highs[idx_after] >= ce_mid).any()):
                    deeper_unmit = False

            if not (inside_belly or deeper_unmit):
                continue

            trap_kind = "sl_inside_poi_belly" if inside_belly else "deeper_unmitigated_poi_behind_sl"
            outer_edge = z_lo if trade_side == "buy" else z_hi
            dist_outer_r = ((sl - outer_edge) if trade_side == "buy" else (outer_edge - sl)) / risk
            traps.append(
                {
                    "timeframe": tf_name,
                    "zone_kind": str(z.kind),
                    "trap_kind": trap_kind,
                    "lower": round(z_lo, 6),
                    "upper": round(z_hi, 6),
                    "sl_to_outer_edge_r": round(dist_outer_r, 3),
                }
            )

    traps.sort(key=lambda item: (0 if item["trap_kind"] == "sl_inside_poi_belly" else 1, abs(item["sl_to_outer_edge_r"])))
    return traps[:3]


def _detect_recent_prior_sweep_reclaim(
    *,
    causal_trig: pd.DataFrame,
    causal_setup: pd.DataFrame,
    trade_side: str,
    trig_atr: float,
    swing_left: int,
) -> bool:
    sw_left = max(1, int(swing_left))
    if len(causal_trig) < max(6, 2 * sw_left + 2):
        return False
    sweep_win = min(len(causal_trig), max(8, sw_left * 4))
    recent = causal_trig.tail(sweep_win)
    recent_min_lo = float(recent["low"].min())
    recent_max_hi = float(recent["high"].max())
    last_close = float(causal_trig["close"].iloc[-1])
    pen_eps = 0.02 * trig_atr
    want_kind = "low" if trade_side == "buy" else "high"
    recent_start_ts = pd.to_datetime(recent["datetime"].iloc[0], utc=True)
    trig_all_dts = pd.to_datetime(causal_trig["datetime"], utc=True)
    trig_all_closes = causal_trig["close"].to_numpy(dtype=float)

    for frame_src, tail_n in ((causal_trig.iloc[:-1], 100), (causal_setup, 60)):
        if frame_src is None or frame_src.empty or len(frame_src) < (2 * sw_left + 1):
            continue
        sub = frame_src.tail(tail_n).reset_index(drop=True)
        sub_dts = pd.to_datetime(sub["datetime"], utc=True)
        for sw in confirmed_swings(sub, left=sw_left, right=sw_left):
            if sw.kind != want_kind:
                continue
            sw_ts = pd.Timestamp(sub_dts.iloc[sw.index])
            if (sw.index + sw_left) < len(sub_dts) and pd.Timestamp(sub_dts.iloc[sw.index + sw_left]) >= recent_start_ts:
                if frame_src is not causal_setup:
                    continue
            lvl = float(sw.price)
            between_mask = (trig_all_dts > sw_ts) & (trig_all_dts < recent_start_ts)
            if bool(between_mask.any()):
                between_closes = trig_all_closes[between_mask.to_numpy()]
                if trade_side == "buy" and bool((between_closes < (lvl - pen_eps)).any()):
                    continue
                if trade_side == "sell" and bool((between_closes > (lvl + pen_eps)).any()):
                    continue
            if trade_side == "buy":
                if recent_min_lo < (lvl - pen_eps) and last_close > lvl:
                    return True
            else:
                if recent_max_hi > (lvl + pen_eps) and last_close < lvl:
                    return True
    return False


def compute_anti_hunt_forensics(
    *,
    causal_trig: pd.DataFrame,
    causal_setup: pd.DataFrame,
    causal_macro: pd.DataFrame,
    setup_tf: str = "1h",
    macro_tf: str = "4h",
    entry_utc: pd.Timestamp,
    trade_side: str,
    entry: float,
    sl: float,
    swing_left: int = 2,
) -> dict[str, Any]:
    side_norm = str(trade_side or "").strip().lower()
    if (
        side_norm not in ("buy", "sell")
        or causal_trig is None
        or causal_trig.empty
        or not (math.isfinite(entry) and math.isfinite(sl))
    ):
        return {
            "exposure_score": 0,
            "exposure_tier": "INSUFFICIENT_DATA",
            "vulnerability_flags": [],
            "unswept_magnets": [],
            "poi_belly_traps": [],
            "mid_air_clamped_sl": False,
            "recent_structure_extremum": None,
            "prior_sweep_reclaim_detected": False,
            "dealing_range_position_pct": None,
            "stealth_remediation_hints": [],
        }

    directional_risk = (entry - sl) if side_norm == "buy" else (sl - entry)
    if directional_risk <= 1e-12:
        return {
            "exposure_score": 0,
            "exposure_tier": "INSUFFICIENT_DATA",
            "vulnerability_flags": [],
            "unswept_magnets": [],
            "poi_belly_traps": [],
            "mid_air_clamped_sl": False,
            "recent_structure_extremum": None,
            "prior_sweep_reclaim_detected": False,
            "dealing_range_position_pct": None,
            "stealth_remediation_hints": [],
        }

    trig_atr = _safe_positive_atr(causal_trig, 14)
    if trig_atr <= 1e-12:
        trig_atr = max(directional_risk * 0.5, 1e-6)

    sw_left = max(1, int(swing_left))
    entry_ts = pd.Timestamp(entry_utc)
    entry_ts = entry_ts.tz_localize("UTC") if entry_ts.tzinfo is None else entry_ts.tz_convert("UTC")

    flags: list[str] = []

    magnets = _collect_unswept_magnets_near_sl(
        causal_trig=causal_trig,
        causal_setup=causal_setup,
        causal_macro=causal_macro,
        trade_side=side_norm,
        entry=entry,
        sl=sl,
        risk=directional_risk,
        trig_atr=trig_atr,
        swing_left=sw_left,
    )
    if magnets:
        flags.append("UNSWEPT_LIQUIDITY_MAGNET_AT_SL")

    poi_traps = _collect_same_side_poi_belly_traps(
        causal_setup=causal_setup,
        causal_macro=causal_macro,
        setup_tf=setup_tf,
        macro_tf=macro_tf,
        entry_utc=entry_ts,
        trade_side=side_norm,
        sl=sl,
        risk=directional_risk,
        swing_left=sw_left,
    )
    if poi_traps:
        flags.append("SL_INSIDE_SAME_SIDE_HTF_POI_BELLY")

    retest_win = min(len(causal_trig), max(6, sw_left * 3))
    recent_trig = causal_trig.tail(retest_win)
    if side_norm == "buy":
        struct_ext = float(recent_trig["low"].min())
        mid_air_clamped = bool(sl > (struct_ext - 0.05 * trig_atr))
    else:
        struct_ext = float(recent_trig["high"].max())
        mid_air_clamped = bool(sl < (struct_ext + 0.05 * trig_atr))
    if mid_air_clamped:
        flags.append("MID_AIR_CLAMPED_SL")

    prior_sweep_ok = _detect_recent_prior_sweep_reclaim(
        causal_trig=causal_trig,
        causal_setup=causal_setup,
        trade_side=side_norm,
        trig_atr=trig_atr,
        swing_left=sw_left,
    )
    if not prior_sweep_ok:
        flags.append("PRE_SWEEP_COLD_ENTRY")

    dr_src = causal_setup.tail(24) if (causal_setup is not None and len(causal_setup) >= 6) else causal_trig.tail(48)
    dr_pos: float | None = None
    if not dr_src.empty:
        dr_hi = float(dr_src["high"].max())
        dr_lo = float(dr_src["low"].min())
        if math.isfinite(dr_hi) and math.isfinite(dr_lo) and (dr_hi - dr_lo) > 1e-12:
            raw_pos = (entry - dr_lo) / (dr_hi - dr_lo)
            dr_pos = round(max(0.0, min(1.0, raw_pos)), 4)
            if (side_norm == "buy" and raw_pos > 0.58) or (side_norm == "sell" and raw_pos < 0.42):
                flags.append("UNFAVORABLE_DEALING_RANGE_CHASE")

    score = min(100, sum(ANTI_HUNT_FLAG_WEIGHTS[f] for f in flags))
    if score >= 50:
        tier = "EXPOSED_BAIT"
    elif score >= 25:
        tier = "MODERATE"
    else:
        tier = "STEALTH"

    hints = [ANTI_HUNT_REMEDIATION_MAP[f] for f in flags if f in ANTI_HUNT_REMEDIATION_MAP]

    return {
        "exposure_score": int(score),
        "exposure_tier": tier,
        "vulnerability_flags": flags,
        "unswept_magnets": magnets,
        "poi_belly_traps": poi_traps,
        "mid_air_clamped_sl": mid_air_clamped,
        "recent_structure_extremum": round(struct_ext, 6),
        "prior_sweep_reclaim_detected": bool(prior_sweep_ok),
        "dealing_range_position_pct": dr_pos,
        "stealth_remediation_hints": hints,
    }


def inspect_trade_xray(
    manifest_path: Path,
    *,
    flow_id: str | None = None,
    outcome_filter: str | None = "SL",
    limit: int = 5,
    root_dir: Path | None = None,
) -> dict[str, Any]:
    manifest_p = Path(manifest_path).resolve()
    if not manifest_p.exists():
        raise FileNotFoundError(f"Manifest not found: {manifest_p}")
    if isinstance(limit, bool) or int(limit) <= 0:
        raise ValueError("limit must be a positive integer.")

    payload = json.loads(manifest_p.read_text(encoding="utf-8"))
    raw_trades = payload.get("trades") or []
    base_root = resolve_root_dir(root_dir)
    roster = get_flows_roster_ssot(root_dir=base_root)

    if not raw_trades:
        return {
            "manifest_path": str(manifest_p),
            "flow_id": flow_id.strip().upper() if flow_id else None,
            "outcome_filter": outcome_filter,
            "count": 0,
            "trades": [],
        }

    df = pd.DataFrame(raw_trades)
    df["flow_id_up"] = df["flow_id"].astype(str).str.strip().str.upper()
    df["outcome_up"] = df["outcome"].astype(str).str.strip().str.upper()

    if flow_id and str(flow_id).strip():
        want_fid = str(flow_id).strip().upper()
        df = df[df["flow_id_up"] == want_fid].reset_index(drop=True)

    if outcome_filter is not None and str(outcome_filter).strip().upper() not in ("", "ALL", "*"):
        want_oc = str(outcome_filter).strip().upper()
        df = df[df["outcome_up"] == want_oc].reset_index(drop=True)
    else:
        df = df[df["outcome_up"] != "OPEN"].reset_index(drop=True)

    if df.empty:
        return {
            "manifest_path": str(manifest_p),
            "flow_id": flow_id.strip().upper() if flow_id else None,
            "outcome_filter": outcome_filter,
            "count": 0,
            "trades": [],
        }

    df["entry_utc"] = pd.to_datetime(df["entry_utc"], format="ISO8601", utc=True)
    if "exit_utc" in df.columns:
        df["exit_utc"] = pd.to_datetime(df["exit_utc"], format="ISO8601", utc=True)
    else:
        df["exit_utc"] = df["entry_utc"]
    df = df.sort_values("entry_utc", kind="mergesort").tail(int(limit)).reset_index(drop=True)

    extra_tfs: set[str] = set()
    for fid in df["flow_id_up"].unique().tolist():
        f_meta = roster["flows"].get(str(fid))
        if f_meta:
            for tf_v in f_meta["timeframes"].values():
                if tf_v:
                    extra_tfs.add(str(tf_v))
        else:
            extra_tfs.update({"5min", "15min", "1h", "4h"})

    min_entry_utc = df["entry_utc"].min()
    raw_start = payload.get("start_utc")
    if raw_start:
        ts_start = pd.Timestamp(raw_start)
        start_utc = ts_start.tz_localize("UTC") if ts_start.tzinfo is None else ts_start.tz_convert("UTC")
    else:
        start_utc = min_entry_utc
    if min_entry_utc < start_utc:
        start_utc = min_entry_utc

    frames_by_sym, streams_by_sym = _load_symbol_frames_and_streams(
        df["symbol"].astype(str).unique().tolist(),
        extra_tfs,
        start_utc,
        base_root,
    )

    trades_xray: list[dict[str, Any]] = []
    for rec in df.to_dict(orient="records"):
        fid = str(rec["flow_id_up"])
        sym = str(rec["symbol"]).strip()
        side = str(rec["side"]).strip().lower()
        entry_utc: pd.Timestamp = rec["entry_utc"]
        exit_utc: pd.Timestamp = rec["exit_utc"]
        entry_px = float(rec["entry"])
        sl_px = float(rec["sl"])
        tp_px = float(rec.get("tp", entry_px))
        risk = max(float(rec.get("risk") or abs(entry_px - sl_px)), 1e-9)

        f_meta = roster["flows"].get(fid)
        if f_meta:
            tfs = f_meta["timeframes"]
            trig_tf = str(tfs["trigger_tf"])
            setup_tf = str(tfs["setup_tf"])
            macro_tf = str(tfs["macro_tf"])
            htf_tf = str(tfs["htf_bias_tf"]) if tfs.get("htf_bias_tf") else None
            sw_left = int(f_meta["key_params"].get("swing_left") or 2)
        else:
            trig_tf, setup_tf, macro_tf, htf_tf = "5min", "15min", "1h", None
            sw_left = 2

        snap_flow_cfg: dict[str, Any] | None = None
        cfg_snap_obj = payload.get("config_snapshot")
        if isinstance(cfg_snap_obj, dict):
            exp_snap_map = cfg_snap_obj.get("experimental_flows")
            if isinstance(exp_snap_map, dict) and isinstance(exp_snap_map.get(fid), dict):
                snap_flow_cfg = exp_snap_map[fid]
            elif isinstance(cfg_snap_obj.get("symbols"), dict):
                sym_slots = cfg_snap_obj["symbols"].get(sym)
                if isinstance(sym_slots, dict) and isinstance(sym_slots.get(fid), dict):
                    snap_flow_cfg = sym_slots[fid]
        if snap_flow_cfg is None and isinstance(payload.get("effective_config"), dict):
            eff_flows_map = payload["effective_config"].get("flows")
            if isinstance(eff_flows_map, dict) and isinstance(eff_flows_map.get(fid), dict):
                snap_flow_cfg = eff_flows_map[fid]
        if isinstance(snap_flow_cfg, dict):
            if snap_flow_cfg.get("trigger_tf") in TIMEFRAMES:
                trig_tf = str(snap_flow_cfg["trigger_tf"])
            if snap_flow_cfg.get("setup_tf") in TIMEFRAMES:
                setup_tf = str(snap_flow_cfg["setup_tf"])
            if snap_flow_cfg.get("macro_tf") in TIMEFRAMES:
                macro_tf = str(snap_flow_cfg["macro_tf"])
            if "htf_bias_tf" in snap_flow_cfg:
                raw_htf = snap_flow_cfg.get("htf_bias_tf")
                htf_tf = str(raw_htf) if (raw_htf and str(raw_htf) in TIMEFRAMES) else None
            if isinstance(snap_flow_cfg.get("swing_left"), int) and not isinstance(snap_flow_cfg.get("swing_left"), bool):
                sw_left = max(1, int(snap_flow_cfg["swing_left"]))

        sym_frames = frames_by_sym.get(sym, {})
        for tf_name in (trig_tf, setup_tf, macro_tf, htf_tf):
            if tf_name and tf_name in TIMEFRAMES:
                _ensure_tf_frame(sym_frames, tf_name)

        causal_trig = _slice_closed_bars_no_lookahead(sym_frames.get(trig_tf, pd.DataFrame()), trig_tf, entry_utc)
        causal_setup = _slice_closed_bars_no_lookahead(sym_frames.get(setup_tf, pd.DataFrame()), setup_tf, entry_utc)
        causal_macro = _slice_closed_bars_no_lookahead(sym_frames.get(macro_tf, pd.DataFrame()), macro_tf, entry_utc)
        causal_htf = (
            _slice_closed_bars_no_lookahead(sym_frames.get(htf_tf, pd.DataFrame()), htf_tf, entry_utc)
            if htf_tf
            else pd.DataFrame()
        )

        candles_payload: dict[str, Any] = {
            "trigger_tf": {"timeframe": trig_tf, "bars": _serialize_bars(causal_trig, trig_tf, 12)},
            "setup_tf": {"timeframe": setup_tf, "bars": _serialize_bars(causal_setup, setup_tf, 8)},
            "macro_tf": {"timeframe": macro_tf, "bars": _serialize_bars(causal_macro, macro_tf, 6)},
        }
        structure_bias: dict[str, str | None] = {
            "trigger_tf": determine_structure_bias(causal_trig.tail(120).reset_index(drop=True), left=sw_left)
            if not causal_trig.empty
            else None,
            "setup_tf": determine_structure_bias(causal_setup.tail(120).reset_index(drop=True), left=sw_left)
            if not causal_setup.empty
            else None,
            "macro_tf": determine_structure_bias(causal_macro.tail(80).reset_index(drop=True), left=sw_left)
            if not causal_macro.empty
            else None,
        }
        if htf_tf:
            candles_payload["htf_bias_tf"] = {"timeframe": htf_tf, "bars": _serialize_bars(causal_htf, htf_tf, 6)}
            structure_bias["htf_bias_tf"] = (
                determine_structure_bias(causal_htf.tail(80).reset_index(drop=True), left=sw_left)
                if not causal_htf.empty
                else None
            )

        ema21_dist = {
            "setup_tf": _ema21_distance_in_atr(causal_setup, entry_px),
            "macro_tf": _ema21_distance_in_atr(causal_macro, entry_px),
        }

        opposing_obs: list[dict[str, Any]] = []
        opposing_obs.extend(
            _find_alive_opposing_order_blocks(
                causal_setup,
                timeframe=setup_tf,
                trade_side=side,
                entry=entry_px,
                risk=risk,
                swing_left=sw_left,
            )
        )
        opposing_obs.extend(
            _find_alive_opposing_order_blocks(
                causal_macro,
                timeframe=macro_tf,
                trade_side=side,
                entry=entry_px,
                risk=risk,
                swing_left=sw_left,
            )
        )
        if htf_tf and not causal_htf.empty:
            opposing_obs.extend(
                _find_alive_opposing_order_blocks(
                    causal_htf,
                    timeframe=htf_tf,
                    trade_side=side,
                    entry=entry_px,
                    risk=risk,
                    swing_left=sw_left,
                )
            )
        opposing_obs.sort(key=lambda item: (item["distance_r"], item["formed_at_utc"]))

        excursion = _compute_trade_excursion(rec, streams_by_sym.get(sym))
        anti_hunt = compute_anti_hunt_forensics(
            causal_trig=causal_trig,
            causal_setup=causal_setup,
            causal_macro=causal_macro,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            entry_utc=entry_utc,
            trade_side=side,
            entry=entry_px,
            sl=sl_px,
            swing_left=sw_left,
        )

        trades_xray.append(
            {
                "flow_id": fid,
                "symbol": sym,
                "side": side,
                "entry_utc": entry_utc.isoformat(),
                "exit_utc": exit_utc.isoformat(),
                "entry": entry_px,
                "sl": sl_px,
                "tp": tp_px,
                "risk": risk,
                "outcome": str(rec["outcome_up"]),
                "r_mult": float(rec.get("r_mult", 0.0)),
                "tick_exact": bool(rec.get("tick_exact", False)),
                "note": str(rec.get("note") or ""),
                "lifecycle_note": str(rec.get("lifecycle_note") or ""),
                "timeframes": {
                    "trigger_tf": trig_tf,
                    "setup_tf": setup_tf,
                    "macro_tf": macro_tf,
                    "htf_bias_tf": htf_tf,
                },
                "candles": candles_payload,
                "structure_bias": structure_bias,
                "ema21_distance_atr": ema21_dist,
                "opposing_order_blocks": opposing_obs[:5],
                "anti_hunt_forensics": anti_hunt,
                "mfe_r": excursion["mfe_r"],
                "mae_r": excursion["mae_r"],
                "post_sl_1r_12h": excursion["post_sl_1r_12h"],
                "post_sl_extra_mae_r": excursion["post_sl_extra_mae_r"],
                "sl_pathology": excursion["sl_pathology"],
            }
        )

    return {
        "manifest_path": str(manifest_p),
        "flow_id": flow_id.strip().upper() if flow_id else None,
        "outcome_filter": outcome_filter,
        "count": len(trades_xray),
        "trades": trades_xray,
    }

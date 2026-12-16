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
from app.ohlcv_store import ParquetOHLCVStore
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from app.smc_strategy import SMCZone, determine_structure_bias, find_order_blocks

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
    r = ordered["r_mult"].astype(float)
    gross_win = float(r[r > 0.0].sum())
    gross_loss = float(-r[r < 0.0].sum())
    pf = round(gross_win / gross_loss, 2) if gross_loss > 1e-9 else (99.0 if gross_win > 0.0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max()) if len(eq) else 0.0
    oc = ordered["outcome"].astype(str).str.upper()
    win_mask = oc.isin(["TP", "TRAIL"]) | ((r > 0.0) & (~oc.isin(["SL", "BE"])))
    wr_pct = round(float(win_mask.mean() * 100.0), 1)
    return {
        "n": int(len(ordered)),
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": wr_pct,
        "max_dd_r": round(mdd, 2),
    }


def evaluate_graduation_gates(
    manifest_path: Path,
    *,
    root_dir: Path | None = None,
    min_trades: int = 15,
    min_pf: float = 1.30,
    max_dd_r: float = 6.5,
) -> dict[str, Any]:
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
        closed_df["r_mult"] = closed_df["r_mult"].astype(float)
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

        reasons: list[str] = []
        ok_n = n >= int(min_trades)
        ok_pf = pf >= float(min_pf)
        ok_net = net_r > 0.0
        ok_dd = mdd_r <= float(max_dd_r)
        ok_tick = (tick_n < 3) or (tick_net_r >= 0.0)
        is_creeping_sl = bool(flow_sl_drift.get("alert"))
        ok_sl_drift = not is_creeping_sl
        meets_live = ok_n and ok_pf and ok_net and ok_dd and ok_tick and ok_sl_drift
        creeping_sl_warning = False

        reasons.append(f"n={n} ({'>=' if ok_n else '<'} {int(min_trades)})")
        reasons.append(f"pf={pf:.2f} ({'>=' if ok_pf else '<'} {float(min_pf):.2f})")
        reasons.append(f"net_r={net_r:+.2f}R ({'> 0' if ok_net else '<= 0'})")
        reasons.append(f"max_dd_r={mdd_r:.2f}R ({'<=' if ok_dd else '>'} {float(max_dd_r):.2f}R)")
        if tick_n >= 3:
            reasons.append(f"tick_net_r={tick_net_r:+.2f}R on tick_n={tick_n} ({'>= 0' if ok_tick else '< 0'})")
        else:
            reasons.append(f"tick_n={tick_n} (< 3, tick gate neutral)")
        reasons.append(
            f"sl_drift={flow_sl_drift['drift_status']} "
            f"(prior={flow_sl_drift['prior_sl_pct']:.1f}%->tail={flow_sl_drift['tail_sl_pct']:.1f}%, "
            f"slope={flow_sl_drift['daily_sl_slope_pct_per_day']:+.2f}%/d)"
        )

        if cur_mode == "PAPER":
            if is_creeping_sl:
                reasons.append("promotion_blocked: CREEPING_SL_ALERT active at window tail")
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
                rec = "KEEP_LIVE"

        flow_sl_drift_with_badge = dict(flow_sl_drift)
        flow_sl_drift_with_badge["badge"] = format_sl_drift_badge(flow_sl_drift)
        summary[rec].append(fid)
        flows_report[fid] = {
            "flow_id": fid,
            "symbol": flow_info["symbol"],
            "enabled": flow_info["enabled"],
            "current_mode": cur_mode,
            "n": n,
            "net_r": net_r,
            "pf": pf,
            "wr_pct": wr_pct,
            "max_dd_r": mdd_r,
            "h1_net_r": h1_net_r,
            "h2_net_r": h2_net_r,
            "tick_n": tick_n,
            "tick_net_r": tick_net_r,
            "tick_pf": tick_pf,
            "sl_drift": flow_sl_drift_with_badge,
            "creeping_sl_warning": creeping_sl_warning,
            "meets_live_standard": meets_live,
            "recommendation": rec,
            "reasons": reasons,
        }

    creeping_sl_alerts = [fid for fid, r in flows_report.items() if bool(r["sl_drift"].get("alert"))]
    return {
        "manifest_path": str(manifest_p),
        "start_utc": payload.get("start_utc"),
        "mid_utc": mid_ts.isoformat() if mid_ts is not None else None,
        "criteria": {
            "min_trades": int(min_trades),
            "min_pf": float(min_pf),
            "max_dd_r": float(max_dd_r),
        },
        "creeping_sl_alerts": creeping_sl_alerts,
        "summary": summary,
        "flows": flows_report,
    }


def _read_parquet_frame_if_exists(base_dir: Path, tf: str, symbol: str) -> pd.DataFrame:
    fp = base_dir / tf / symbol.strip().upper() / "data.parquet"
    if not fp.exists() or not fp.is_file():
        return pd.DataFrame()
    store = ParquetOHLCVStore(str(base_dir))
    df = store.load_frame(tf, symbol)
    if df is None or df.empty or "datetime" not in df.columns:
        return pd.DataFrame()
    out = df.copy()
    out["datetime"] = pd.to_datetime(out["datetime"], format="ISO8601", utc=True)
    return out.sort_values("datetime", kind="mergesort").reset_index(drop=True)


def _load_symbol_frames_and_streams(
    symbols: list[str],
    extra_tfs: set[str],
    start_utc: pd.Timestamp,
    base_root: Path,
) -> tuple[dict[str, dict[str, pd.DataFrame]], dict[str, SymbolPriceStream]]:
    main_ohlcv_dir = base_root / "data" / "parquet_ohlcv"
    tune_ohlcv_dir = base_root / "data" / "tuning" / "ohlcv"
    parquet_ticks_dir = base_root / "data" / "parquet_ticks"
    wanted_tfs = sorted(set(BASE_LOAD_TIMEFRAMES) | {tf for tf in extra_tfs if tf in TIMEFRAMES})

    frames_by_sym: dict[str, dict[str, pd.DataFrame]] = {}
    streams_by_sym: dict[str, SymbolPriceStream] = {}

    for sym in sorted({str(s).strip() for s in symbols if str(s).strip()}):
        sym_frames: dict[str, pd.DataFrame] = {}
        for tf in wanted_tfs:
            df_main = _read_parquet_frame_if_exists(main_ohlcv_dir, tf, sym)
            df_tune = _read_parquet_frame_if_exists(tune_ohlcv_dir, tf, sym)
            if not df_main.empty and not df_tune.empty:
                merged = pd.concat([df_tune, df_main], ignore_index=True)
                sym_frames[tf] = (
                    merged.drop_duplicates("datetime", keep="last")
                    .sort_values("datetime", kind="mergesort")
                    .reset_index(drop=True)
                )
            elif not df_main.empty:
                sym_frames[tf] = df_main
            elif not df_tune.empty:
                sym_frames[tf] = df_tune
        for tf in extra_tfs:
            if tf in TIMEFRAMES:
                _ensure_tf_frame(sym_frames, tf)
        frames_by_sym[sym] = sym_frames
        streams_by_sym[sym] = SymbolPriceStream(sym, sym_frames, start_utc, parquet_ticks_dir)

    return frames_by_sym, streams_by_sym


def _lifecycle_mfe_floor(note: str, r_mult: float, tp_rr: float) -> float:
    floor_r = max(0.0, r_mult)
    up = note.upper()
    if "BE1.2R" in up:
        floor_r = max(floor_r, 1.2)
    if "PART50%" in up or "DEFLOCK" in up or "EXT1" in up:
        floor_r = max(floor_r, round(0.85 * tp_rr, 3))
    if "PRENEWS" in up:
        floor_r = max(floor_r, 0.35)
    return floor_r


def _compute_trade_excursion(
    row: dict[str, Any],
    stream: SymbolPriceStream | None,
) -> dict[str, Any]:
    side = str(row.get("side") or "").lower()
    entry = float(row["entry"])
    sl = float(row["sl"])
    tp = float(row.get("tp", entry))
    risk = max(float(row.get("risk") or abs(entry - sl)), 1e-9)
    tp_rr = abs(tp - entry) / risk if risk > 0 else 1.5
    r_mult = float(row.get("r_mult", 0.0))
    lc_raw = str(row.get("lifecycle_note") or "")
    mfe_floor = _lifecycle_mfe_floor(lc_raw, r_mult, tp_rr)
    outcome = str(row.get("outcome") or "").upper()

    entry_ts: pd.Timestamp = row["entry_utc"]
    exit_raw = row.get("exit_utc")
    exit_ts: pd.Timestamp = exit_raw if isinstance(exit_raw, pd.Timestamp) and pd.notna(exit_raw) else entry_ts

    if stream is None or (len(stream.tick_msc) == 0 and len(stream.sub_msc) == 0):
        return {
            "mfe_r": round(mfe_floor, 3),
            "mae_r": 1.0 if outcome == "SL" else 0.0,
            "post_sl_1r_12h": False,
            "post_sl_extra_mae_r": 0.0,
            "sl_pathology": "NO_LOCAL_PRICE_PATH" if outcome == "SL" else "",
        }

    en_msc = int(entry_ts.timestamp() * 1000)
    ex_msc = max(en_msc, int(exit_ts.timestamp() * 1000))
    dur_days = max(2, int(np.ceil((ex_msc - en_msc) / 86_400_000.0)) + 2)

    t_arr, bid_arr, ask_arr, _ = stream.slice_after(en_msc - 1000, max_days=dur_days)
    px_arr = bid_arr if side == "buy" else ask_arr

    if len(t_arr) > 0:
        i0 = int(np.searchsorted(t_arr, en_msc, side="left"))
        i1 = int(np.searchsorted(t_arr, ex_msc, side="right"))
        in_px = px_arr[i0:i1]
    else:
        in_px = np.empty(0, dtype=np.float64)

    has_in_path = len(in_px) > 0
    if has_in_path:
        if side == "buy":
            mfe_r = max(mfe_floor, (float(np.max(in_px)) - entry) / risk)
            mae_r = max(0.0, (entry - float(np.min(in_px))) / risk)
        else:
            mfe_r = max(mfe_floor, (entry - float(np.min(in_px))) / risk)
            mae_r = max(0.0, (float(np.max(in_px)) - entry) / risk)
    else:
        mfe_r = mfe_floor
        mae_r = 1.0 if outcome == "SL" else 0.0

    if outcome == "SL":
        mae_r = max(mae_r, 1.0)

    reached_1r = False
    extra_mae = 0.0
    sl_bucket = ""

    if outcome == "SL":
        horizon_12h = ex_msc + 12 * 3_600_000
        if len(t_arr) > 0:
            p0 = int(np.searchsorted(t_arr, ex_msc, side="right"))
            p1 = int(np.searchsorted(t_arr, horizon_12h, side="right"))
            post_px = px_arr[p0:p1]
        else:
            post_px = np.empty(0, dtype=np.float64)

        if not has_in_path and len(post_px) == 0:
            sl_bucket = "NO_LOCAL_PRICE_PATH"
        else:
            if len(post_px) > 0:
                if side == "buy":
                    hits = np.nonzero(post_px >= entry + 1.0 * risk)[0]
                    if len(hits) > 0:
                        reached_1r = True
                        k = int(hits[0])
                        extra_mae = max(0.0, (sl - float(np.min(post_px[: k + 1]))) / risk)
                    else:
                        extra_mae = max(0.0, (sl - float(np.min(post_px))) / risk)
                else:
                    hits = np.nonzero(post_px <= entry - 1.0 * risk)[0]
                    if len(hits) > 0:
                        reached_1r = True
                        k = int(hits[0])
                        extra_mae = max(0.0, (float(np.max(post_px[: k + 1])) - sl) / risk)
                    else:
                        extra_mae = max(0.0, (float(np.max(post_px)) - sl) / risk)

            if reached_1r and extra_mae <= 0.75 and mfe_r < 0.65:
                sl_bucket = "STOP_HUNT_INDUCEMENT"
            elif mfe_r >= 0.65:
                sl_bucket = "GIVEBACK_OPPOSING_BARRIER"
            elif reached_1r and extra_mae > 0.75:
                sl_bucket = "DEEP_EARLY_ENTRY"
            else:
                sl_bucket = "WRONG_BIAS_OR_CHASE"

    return {
        "mfe_r": round(mfe_r, 3),
        "mae_r": round(mae_r, 3),
        "post_sl_1r_12h": reached_1r,
        "post_sl_extra_mae_r": round(extra_mae, 3),
        "sl_pathology": sl_bucket,
    }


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
        open_ts = pd.Timestamp(row.datetime).tz_convert("UTC")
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
    if int(limit) <= 0:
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
    start_utc = pd.Timestamp(raw_start).tz_convert("UTC") if raw_start else min_entry_utc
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

from __future__ import annotations

import math
from typing import Sequence

import numpy as np

from .market_tensor import PriceStreamTensor


def first_true_offset(mask: np.ndarray) -> int | None:
    arr = np.asarray(mask, dtype=bool)
    if arr.size == 0 or not bool(arr.any()):
        return None
    return int(np.argmax(arr))


def windowed_first_true_offset(
    timestamps_msc: np.ndarray,
    values: np.ndarray,
    win_start_msc: int,
    win_end_msc: int,
    *,
    is_buy: bool,
    trig_px: float,
    floor_px: float,
) -> int | None:
    if timestamps_msc.size != values.size:
        raise ValueError(f"timestamps_msc ({timestamps_msc.size}) and values ({values.size}) length mismatch")
    if timestamps_msc.size == 0 or int(win_end_msc) < int(win_start_msc):
        return None
    i0 = int(np.searchsorted(timestamps_msc, int(win_start_msc), side="left"))
    i1 = int(np.searchsorted(timestamps_msc, int(win_end_msc), side="right"))
    if i0 >= i1:
        return None
    seg = values[i0:i1]
    cond = (seg >= trig_px) & (seg > floor_px) if is_buy else (seg <= trig_px) & (seg < floor_px)
    sub_off = first_true_offset(cond)
    if sub_off is None:
        return None
    return i0 + sub_off


def lifecycle_mfe_floor(note: str, r_mult: float, tp_rr: float) -> float:
    r_val = float(r_mult)
    tp_val = float(tp_rr)
    floor_r = max(0.0, r_val) if math.isfinite(r_val) else 0.0
    safe_tp_rr = max(0.0, tp_val) if math.isfinite(tp_val) else 0.0
    up = str(note or "").upper()
    if "BE1.2R" in up:
        floor_r = max(floor_r, 1.2)
    if "PART50%" in up or "DEFLOCK" in up or "EXT1" in up:
        floor_r = max(floor_r, round(0.85 * safe_tp_rr, 3))
    if "PRENEWS" in up:
        floor_r = max(floor_r, 0.35)
    return floor_r


def _compute_single_path_excursion(
    *,
    en_msc: int,
    ex_msc: int,
    is_buy: bool,
    entry: float,
    sl: float,
    tp: float,
    risk: float,
    r_mult: float,
    outcome: str,
    lifecycle_note: str,
    stream: PriceStreamTensor | None,
) -> dict[str, object]:
    raw_risk = float(risk)
    eff_risk = max(raw_risk, 1e-9) if math.isfinite(raw_risk) else 1e-9
    entry_f = float(entry)
    sl_f = float(sl)
    tp_f = float(tp)
    rm_f = float(r_mult)
    tp_rr = (
        abs(tp_f - entry_f) / eff_risk
        if (math.isfinite(tp_f) and math.isfinite(entry_f) and eff_risk > 0.0)
        else 1.5
    )
    mfe_floor = lifecycle_mfe_floor(lifecycle_note, rm_f, tp_rr)
    oc_up = str(outcome or "").strip().upper()
    en_i = int(en_msc)
    eff_ex_msc = max(en_i, int(ex_msc))
    i64_min_safe = int(np.iinfo(np.int64).min) + 1000

    if stream is None or not math.isfinite(entry_f) or en_i <= i64_min_safe:
        return {
            "mfe_r": round(mfe_floor, 3),
            "mae_r": 1.0 if oc_up == "SL" else 0.0,
            "post_sl_1r_12h": False,
            "post_sl_extra_mae_r": 0.0,
            "sl_pathology": "NO_LOCAL_PRICE_PATH" if oc_up == "SL" else "",
        }
    tk_attr = getattr(stream, "tick_msc", None)
    sb_attr = getattr(stream, "sub_msc", None)
    if tk_attr is not None and sb_attr is not None and len(tk_attr) == 0 and len(sb_attr) == 0:
        return {
            "mfe_r": round(mfe_floor, 3),
            "mae_r": 1.0 if oc_up == "SL" else 0.0,
            "post_sl_1r_12h": False,
            "post_sl_extra_mae_r": 0.0,
            "sl_pathology": "NO_LOCAL_PRICE_PATH" if oc_up == "SL" else "",
        }

    dur_days = max(2, int(np.ceil((eff_ex_msc - int(en_msc)) / 86_400_000.0)) + 2)
    t_arr, bid_arr, ask_arr, _ = stream.slice_after(int(en_msc) - 1000, max_days=dur_days)
    px_arr = bid_arr if is_buy else ask_arr

    if t_arr.size > 0:
        i0 = int(np.searchsorted(t_arr, int(en_msc), side="left"))
        i1 = int(np.searchsorted(t_arr, eff_ex_msc, side="right"))
        in_px = px_arr[i0:i1]
    else:
        in_px = np.empty(0, dtype=np.float64)

    has_in_path = False
    if in_px.size > 0:
        fin_in = in_px[np.isfinite(in_px)]
        if fin_in.size > 0:
            has_in_path = True
            if is_buy:
                mfe_r = max(mfe_floor, (float(np.max(fin_in)) - float(entry)) / eff_risk)
                mae_r = max(0.0, (float(entry) - float(np.min(fin_in))) / eff_risk)
            else:
                mfe_r = max(mfe_floor, (float(entry) - float(np.min(fin_in))) / eff_risk)
                mae_r = max(0.0, (float(np.max(fin_in)) - float(entry)) / eff_risk)
    if not has_in_path:
        mfe_r = mfe_floor
        mae_r = 1.0 if oc_up == "SL" else 0.0

    if oc_up == "SL":
        mae_r = max(mae_r, 1.0)

    reached_1r = False
    extra_mae = 0.0
    sl_bucket = ""

    if oc_up == "SL":
        horizon_12h = eff_ex_msc + 12 * 3_600_000
        if t_arr.size > 0:
            p0 = int(np.searchsorted(t_arr, eff_ex_msc, side="right"))
            p1 = int(np.searchsorted(t_arr, horizon_12h, side="right"))
            raw_post = px_arr[p0:p1]
            post_px = raw_post[np.isfinite(raw_post)]
        else:
            post_px = np.empty(0, dtype=np.float64)

        if not has_in_path and post_px.size == 0:
            sl_bucket = "NO_LOCAL_PRICE_PATH"
        else:
            if post_px.size > 0:
                if is_buy:
                    hit_off = first_true_offset(post_px >= entry_f + eff_risk)
                    if hit_off is not None:
                        reached_1r = True
                        if math.isfinite(sl_f):
                            extra_mae = max(0.0, (sl_f - float(np.min(post_px[: hit_off + 1]))) / eff_risk)
                    elif math.isfinite(sl_f):
                        extra_mae = max(0.0, (sl_f - float(np.min(post_px))) / eff_risk)
                else:
                    hit_off = first_true_offset(post_px <= entry_f - eff_risk)
                    if hit_off is not None:
                        reached_1r = True
                        if math.isfinite(sl_f):
                            extra_mae = max(0.0, (float(np.max(post_px[: hit_off + 1])) - sl_f) / eff_risk)
                    elif math.isfinite(sl_f):
                        extra_mae = max(0.0, (float(np.max(post_px)) - sl_f) / eff_risk)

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


def batch_compute_trade_excursions(
    *,
    entries_msc: Sequence[int] | np.ndarray,
    exits_msc: Sequence[int] | np.ndarray,
    sides_is_buy: Sequence[bool] | np.ndarray,
    entries: Sequence[float] | np.ndarray,
    sls: Sequence[float] | np.ndarray,
    tps: Sequence[float] | np.ndarray,
    risks: Sequence[float] | np.ndarray,
    r_mults: Sequence[float] | np.ndarray,
    outcomes: Sequence[str],
    lifecycle_notes: Sequence[str],
    stream: PriceStreamTensor | None,
) -> dict[str, np.ndarray]:
    en_arr = np.asarray(entries_msc, dtype=np.int64)
    ex_arr = np.asarray(exits_msc, dtype=np.int64)
    buy_arr = np.asarray(sides_is_buy, dtype=bool)
    e_px = np.asarray(entries, dtype=np.float64)
    s_px = np.asarray(sls, dtype=np.float64)
    t_px = np.asarray(tps, dtype=np.float64)
    r_px = np.asarray(risks, dtype=np.float64)
    rm_arr = np.asarray(r_mults, dtype=np.float64)
    n = int(en_arr.shape[0])
    if not (
        ex_arr.shape[0] == n
        and buy_arr.shape[0] == n
        and e_px.shape[0] == n
        and s_px.shape[0] == n
        and t_px.shape[0] == n
        and r_px.shape[0] == n
        and rm_arr.shape[0] == n
        and len(outcomes) == n
        and len(lifecycle_notes) == n
    ):
        raise ValueError("All trade excursion input sequences must have identical length")

    mfe_out = np.empty(n, dtype=np.float64)
    mae_out = np.empty(n, dtype=np.float64)
    post_1r_out = np.zeros(n, dtype=bool)
    extra_mae_out = np.zeros(n, dtype=np.float64)
    sl_class_out: list[str] = [""] * n

    for idx in range(n):
        res = _compute_single_path_excursion(
            en_msc=int(en_arr[idx]),
            ex_msc=int(ex_arr[idx]),
            is_buy=bool(buy_arr[idx]),
            entry=float(e_px[idx]),
            sl=float(s_px[idx]),
            tp=float(t_px[idx]),
            risk=float(r_px[idx]),
            r_mult=float(rm_arr[idx]),
            outcome=str(outcomes[idx]),
            lifecycle_note=str(lifecycle_notes[idx]),
            stream=stream,
        )
        mfe_out[idx] = float(res["mfe_r"])
        mae_out[idx] = float(res["mae_r"])
        post_1r_out[idx] = bool(res["post_sl_1r_12h"])
        extra_mae_out[idx] = float(res["post_sl_extra_mae_r"])
        sl_class_out[idx] = str(res["sl_pathology"])

    return {
        "mfe_r": mfe_out,
        "mae_r": mae_out,
        "post_sl_1r_12h": post_1r_out,
        "post_sl_extra_mae_r": extra_mae_out,
        "sl_pathology": np.asarray(sl_class_out, dtype=object),
    }

from __future__ import annotations

import bisect
from collections import Counter
import json
import math
from pathlib import Path
import sys
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.configs import L1_MAX_MSS_BODY_ATR, get_risk_profile
from app.indicators import atr
from app.sl_drift import compute_rolling_sl_drift
import app.smc_strategy as smc_st
from app.smc_strategy import SMCZone
from app.vector_core import MmapBundle, load_merged_symbol_tensors
import scripts.backtest_live_parity as btlp
from tools.radartrading_ops.diagnostics import _compute_trade_excursion

NY_TZ = ZoneInfo("America/New_York")
OUT_ROOT = ROOT / "scratch" / "week2_smc_rnd"

ALL_TFS = [
    "3min",
    "5min",
    "9min",
    "15min",
    "30min",
    "45min",
    "1h",
    "2h",
    "4h",
    "1d",
]
TICK_MERGE_TFS = {"3min", "5min", "9min", "15min", "30min", "45min", "1h", "2h", "4h"}

W_OOS25_START = pd.Timestamp("2025-08-15T00:00:00Z")
W_OOS25_END = pd.Timestamp("2025-12-31T23:59:59Z")
W_1Y_START = pd.Timestamp("2026-01-01T00:00:00Z")
W_OOSH1_END = pd.Timestamp("2026-08-14T23:59:59Z")
W_AUG15_START = pd.Timestamp("2026-08-15T00:00:00Z")
W_45D_START = pd.Timestamp("2026-11-09T00:00:00Z")
W_END = pd.Timestamp("2026-12-26T23:59:59Z")

_PREP_SYM_CACHE: dict[tuple[str, str], dict[str, Any]] = {}
_SYM_F15_CACHE: dict[str, tuple[pd.DataFrame, np.ndarray, np.ndarray, np.ndarray]] = {}
_BIAS_IDX_CACHE: dict[tuple[str, str, int, int], str | None] = {}
_SWING_IDX_CACHE: dict[tuple[str, str, int, int], tuple[Any, ...]] = {}
_OTE_IDX_CACHE: dict[tuple[Any, ...], tuple[SMCZone, ...]] = {}
_SB_FVG_CACHE: dict[tuple[str, str, int, str], tuple[SMCZone, ...]] = {}


def clear_symbol_caches() -> None:
    _PREP_SYM_CACHE.clear()
    _SYM_F15_CACHE.clear()
    _BIAS_IDX_CACHE.clear()
    _SWING_IDX_CACHE.clear()
    _OTE_IDX_CACHE.clear()
    _SB_FVG_CACHE.clear()


def df_sig(df: pd.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return (0, 0, 0, 0.0)
    dt_i8 = df["datetime"].array.asi8
    cl_arr = df["close"].to_numpy()
    return (n, int(dt_i8[0]), int(dt_i8[-1]), float(cl_arr[-1]))


def install_memoizer() -> None:
    if getattr(btlp, "_W2_RND_MEMO", False):
        return
    caches: dict[str, dict[Any, Any]] = {
        "bias": {},
        "sw": {},
        "ob": {},
        "fvg": {},
        "ifvg": {},
        "mss": {},
        "ctx": {},
    }
    orig_bias = smc_st.determine_structure_bias
    orig_sw = smc_st.confirmed_swings
    orig_ob = smc_st.find_order_blocks
    orig_fvg = smc_st.find_fvgs
    orig_ifvg = smc_st.find_inversion_fvgs
    orig_mss = smc_st.has_mss_displacement
    orig_ctx = btlp._passes_market_context_gate

    def m_bias(frame: pd.DataFrame, left: int = 2, right: int | None = None) -> Any:
        k = (df_sig(frame), int(left), -1 if right is None else int(right))
        c = caches["bias"]
        if k in c:
            return c[k]
        r = orig_bias(frame, left=left, right=right)
        if len(c) > 60000:
            c.clear()
        c[k] = r
        return r

    def m_sw(frame: pd.DataFrame, left: int = 2, right: int = 2) -> list[Any]:
        k = (df_sig(frame), int(left), int(right))
        c = caches["sw"]
        if k in c:
            return list(c[k])
        r = orig_sw(frame, left=left, right=right)
        if len(c) > 80000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_ob(frame: pd.DataFrame, side: Any, left: int = 2, right: int | None = None) -> list[Any]:
        k = (df_sig(frame), str(side), int(left), -1 if right is None else int(right))
        c = caches["ob"]
        if k in c:
            return list(c[k])
        r = orig_ob(frame, side, left=left, right=right)
        if len(c) > 60000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_fvg(frame: pd.DataFrame, side: Any) -> list[Any]:
        k = (df_sig(frame), str(side))
        c = caches["fvg"]
        if k in c:
            return list(c[k])
        r = orig_fvg(frame, side)
        if len(c) > 60000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_ifvg(frame: pd.DataFrame, side: Any) -> list[Any]:
        k = (df_sig(frame), str(side))
        c = caches["ifvg"]
        if k in c:
            return list(c[k])
        r = orig_ifvg(frame, side)
        if len(c) > 40000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_mss(frame: pd.DataFrame, side: Any, displacement_atr: float = 0.5, swing_window: int = 2) -> bool:
        k = (df_sig(frame), str(side), round(float(displacement_atr), 6), int(swing_window))
        c = caches["mss"]
        if k in c:
            return bool(c[k])
        r = bool(orig_mss(frame, side, displacement_atr=displacement_atr, swing_window=swing_window))
        if len(c) > 80000:
            c.clear()
        c[k] = r
        return r

    def m_ctx(
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        *,
        poi_kind: str,
        side: str,
        trig_tf: str,
        setup_tf: str,
        macro_tf: str,
        swing_left: int = 2,
        macro_swing_left: int | None = None,
    ) -> bool:
        k = (
            df_sig(trig_df),
            df_sig(setup_df),
            df_sig(macro_df),
            str(poi_kind),
            str(side),
            str(trig_tf),
            str(setup_tf),
            str(macro_tf),
            int(swing_left),
            int(macro_swing_left or 0),
        )
        c = caches["ctx"]
        if k in c:
            return bool(c[k])
        r = bool(
            orig_ctx(
                trig_df,
                setup_df,
                macro_df,
                poi_kind=poi_kind,
                side=side,
                trig_tf=trig_tf,
                setup_tf=setup_tf,
                macro_tf=macro_tf,
                swing_left=swing_left,
                macro_swing_left=macro_swing_left,
            )
        )
        if len(c) > 80000:
            c.clear()
        c[k] = r
        return r

    smc_st.determine_structure_bias = m_bias
    smc_st.confirmed_swings = m_sw
    smc_st.find_order_blocks = m_ob
    smc_st.find_fvgs = m_fvg
    smc_st.find_inversion_fvgs = m_ifvg
    smc_st.has_mss_displacement = m_mss
    btlp.determine_structure_bias = m_bias
    btlp.confirmed_swings = m_sw
    btlp.find_order_blocks = m_ob
    btlp.has_mss_displacement = m_mss
    btlp._passes_market_context_gate = m_ctx
    setattr(btlp, "_W2_RND_MEMO", True)


def atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def ensure_mmap_exported(symbol: str, start_utc: pd.Timestamp, mmap_tag: str) -> Path:
    mmap_dir = OUT_ROOT / "mmap_cache" / mmap_tag
    manifest_p = mmap_dir / "bundle_manifest.json"
    if not manifest_p.exists():
        settings = get_settings()
        rp = get_risk_profile(symbol)
        t_map, _, st_tensor = load_merged_symbol_tensors(
            symbol,
            ALL_TFS,
            start_utc,
            main_ohlcv_dir=ROOT / settings.ohlcv_dir,
            tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
            parquet_ticks_dir=ROOT / settings.parquet_dir,
            spread_cost=float(rp.spread_cost),
            slippage_cost=float(rp.slippage_cost),
        )
        MmapBundle.export(
            mmap_dir,
            {symbol.upper(): t_map},
            {symbol.upper(): st_tensor},
            start_utc_msc=int(start_utc.timestamp() * 1000),
        )
    return mmap_dir


def attach_symbol_env(
    symbol: str,
    mmap_tag: str,
) -> tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]]:
    clear_symbol_caches()
    install_memoizer()
    mmap_dir = OUT_ROOT / "mmap_cache" / mmap_tag
    att = MmapBundle.attach(mmap_dir)
    frames = att.get_symbol_frames(symbol, ALL_TFS)
    st = att.get_stream_tensor(symbol)
    assert st is not None
    stream = btlp.SymbolPriceStream.from_tensor(st)
    btlp._merge_ohlcv_from_ticks(frames, stream, TICK_MERGE_TFS)
    for tf in ALL_TFS:
        btlp._ensure_tf_frame(frames, tf)
    news_wins = btlp._merge_archived_news_windows(symbol, btlp._precompute_news_windows_msc(symbol))
    return frames, stream, news_wins


def _get_prepped_tf(symbol: str, tf: str, frames: dict[str, pd.DataFrame], with_ny: bool = False) -> dict[str, Any]:
    key = (symbol.upper(), tf)
    rec = _PREP_SYM_CACHE.get(key)
    if rec is None:
        raw = frames.get(tf, pd.DataFrame())
        df = raw.sort_values("datetime").reset_index(drop=True)
        dt_delta = btlp.TIMEFRAMES[tf]
        dts_open = pd.to_datetime(df["datetime"], utc=True)
        cls_ser = dts_open + dt_delta
        rec = {
            "df": df,
            "dt": dt_delta,
            "dts_open": dts_open,
            "dts_ns": dts_open.astype("int64").to_numpy(),
            "cls_ser": cls_ser,
            "cls_list": cls_ser.tolist(),
            "cls_msc": btlp._series_to_epoch_msc(cls_ser),
            "atr": atr(df, 14).to_numpy(dtype=np.float64),
            "opens": df["open"].to_numpy(dtype=np.float64),
            "highs": df["high"].to_numpy(dtype=np.float64),
            "lows": df["low"].to_numpy(dtype=np.float64),
            "closes": df["close"].to_numpy(dtype=np.float64),
        }
        _PREP_SYM_CACHE[key] = rec
    if with_ny and "ny_mins" not in rec:
        ny_dt = rec["cls_ser"].dt.tz_convert(NY_TZ)
        rec["ny_mins"] = (ny_dt.dt.hour.to_numpy(np.int32) * 60) + ny_dt.dt.minute.to_numpy(np.int32)
        rec["ny_ord"] = (
            ny_dt.dt.year.to_numpy(np.int32) * 10000
            + ny_dt.dt.month.to_numpy(np.int32) * 100
            + ny_dt.dt.day.to_numpy(np.int32)
        )
        rec["ny_wday"] = ny_dt.dt.weekday.to_numpy(np.int32)
    return rec


def _get_f15_bundle(
    symbol: str,
    frames: dict[str, pd.DataFrame],
    t_rec: dict[str, Any],
) -> tuple[pd.DataFrame, np.ndarray, np.ndarray, np.ndarray]:
    sym_u = symbol.upper()
    if sym_u not in _SYM_F15_CACHE:
        f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_rec["df"], t_rec["dt"], t_rec["cls_msc"])
        f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)
        _SYM_F15_CACHE[sym_u] = (f15_sorted, f15_msc, f15_atr_msc, f15_atr_arr)
    return _SYM_F15_CACHE[sym_u]


def _cached_bias_at(symbol: str, tf: str, df: pd.DataFrame, idx_end: int, left: int) -> str | None:
    k = (symbol.upper(), tf, int(idx_end), int(left))
    if k not in _BIAS_IDX_CACHE:
        sub = df.iloc[max(0, idx_end - 80) : idx_end].reset_index(drop=True)
        _BIAS_IDX_CACHE[k] = smc_st.determine_structure_bias(sub, left=left)
    return _BIAS_IDX_CACHE[k]


def _cached_swings_at(symbol: str, tf: str, df: pd.DataFrame, idx_end: int, left: int) -> tuple[Any, ...]:
    k = (symbol.upper(), tf, int(idx_end), int(left))
    if k not in _SWING_IDX_CACHE:
        sub = df.iloc[max(0, idx_end - 48) : idx_end].reset_index(drop=True)
        _SWING_IDX_CACHE[k] = tuple(smc_st.confirmed_swings(sub, left=left, right=left))
    return _SWING_IDX_CACHE[k]


def _fast_array_swings(highs: np.ndarray, lows: np.ndarray, left: int) -> tuple[np.ndarray, np.ndarray]:
    n = len(highs)
    w = 2 * left + 1
    if n < w:
        return np.empty(0, dtype=np.int32), np.empty(0, dtype=np.int32)
    hw = np.lib.stride_tricks.sliding_window_view(highs, w)
    lw = np.lib.stride_tricks.sliding_window_view(lows, w)
    hc = hw[:, left]
    lc = lw[:, left]
    sh_mask = (hc > hw[:, :left].max(axis=1)) & (hc > hw[:, left + 1 :].max(axis=1))
    sl_mask = (lc < lw[:, :left].min(axis=1)) & (lc < lw[:, left + 1 :].min(axis=1))
    return (np.flatnonzero(sh_mask) + left).astype(np.int32), (np.flatnonzero(sl_mask) + left).astype(np.int32)


def _fast_mss_check_at(
    t_rec: dict[str, Any],
    i: int,
    side: str,
    disp_mult: float,
    swing_left: int,
) -> bool:
    lo_i = max(0, i - 44)
    sub_h = t_rec["highs"][lo_i : i + 1]
    sub_l = t_rec["lows"][lo_i : i + 1]
    if len(sub_h) < 2 * swing_left + 2:
        return False
    c_px = float(t_rec["closes"][i])
    o_px = float(t_rec["opens"][i])
    if (side == "buy" and c_px <= o_px) or (side == "sell" and c_px >= o_px):
        return False
    sh_idx, sl_idx = _fast_array_swings(sub_h, sub_l, swing_left)
    last_rel = len(sub_h) - 1
    if side == "buy":
        valid_sw = sh_idx[sh_idx < last_rel]
        if valid_sw.size == 0 or c_px <= float(sub_h[valid_sw[-1]]):
            return False
    else:
        valid_sw = sl_idx[sl_idx < last_rel]
        if valid_sw.size == 0 or c_px >= float(sub_l[valid_sw[-1]]):
            return False
    t_win = t_rec["df"].iloc[lo_i : i + 1].reset_index(drop=True)
    return bool(smc_st.has_mss_displacement(t_win, side, displacement_atr=disp_mult, swing_window=swing_left))


def load_peer_ohlcv(symbol: str, tf: str) -> pd.DataFrame:
    p = ROOT / "data" / "ohlcv" / tf / symbol.upper() / "data.parquet"
    if not p.exists():
        return pd.DataFrame()
    df = pd.read_parquet(p)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    return df.sort_values("datetime").drop_duplicates("datetime").reset_index(drop=True)


def build_synthetic_usdx(tf: str) -> pd.DataFrame:
    eur = load_peer_ohlcv("EURUSDC", tf)
    jpy = load_peer_ohlcv("USDJPYC", tf)
    gbp = load_peer_ohlcv("GBPUSDC", tf)
    if eur.empty or jpy.empty or gbp.empty:
        return pd.DataFrame()
    m = eur.merge(jpy, on="datetime", suffixes=("_eur", "_jpy")).merge(gbp, on="datetime")
    if m.empty:
        return pd.DataFrame()
    m = m.sort_values("datetime").reset_index(drop=True)
    scale = 50.14348112
    o = scale * (m["open_eur"].to_numpy(float) ** -0.576) * (m["open_jpy"].to_numpy(float) ** 0.136) * (m["open"].to_numpy(float) ** -0.119)
    c = scale * (m["close_eur"].to_numpy(float) ** -0.576) * (m["close_jpy"].to_numpy(float) ** 0.136) * (m["close"].to_numpy(float) ** -0.119)
    h_raw = scale * (m["low_eur"].to_numpy(float) ** -0.576) * (m["high_jpy"].to_numpy(float) ** 0.136) * (m["low"].to_numpy(float) ** -0.119)
    l_raw = scale * (m["high_eur"].to_numpy(float) ** -0.576) * (m["low_jpy"].to_numpy(float) ** 0.136) * (m["high"].to_numpy(float) ** -0.119)
    hi = np.maximum.reduce([o, c, h_raw, l_raw])
    lo = np.minimum.reduce([o, c, h_raw, l_raw])
    return pd.DataFrame({"datetime": m["datetime"], "open": o, "high": hi, "low": lo, "close": c})


def default_sl_tp_overrides(symbol: str, trig_tf: str) -> dict[str, Any]:
    sym = symbol.upper()
    if sym.startswith("XAU"):
        if trig_tf in ("3min", "5min"):
            return {"sl_min_dist": 10.0, "sl_max_dist": 22.0, "tp_floor_override": 15.0, "tp_ceiling_override": 34.0}
        return {"sl_min_dist": 10.0, "sl_max_dist": 26.0, "tp_floor_override": 14.0, "tp_ceiling_override": 38.0}
    if sym.startswith("BTC"):
        if trig_tf in ("3min", "5min"):
            return {"sl_min_dist": 420.0, "sl_max_dist": 1000.0, "tp_floor_override": 672.0, "tp_ceiling_override": 1750.0}
        return {"sl_min_dist": 420.0, "sl_max_dist": 1150.0, "tp_floor_override": 700.0, "tp_ceiling_override": 1900.0}
    return {}


def _in_sb_killzone(ny_min: int, window_mode: str) -> str | None:
    if window_mode == "ny_am_only":
        return "NY_AM" if 600 <= ny_min <= 660 else None
    if window_mode == "ldn_nyam_60m":
        if 180 <= ny_min <= 240:
            return "LDN"
        if 600 <= ny_min <= 660:
            return "NY_AM"
        return None
    if window_mode == "ldn_nyam_nypm_60m":
        if 180 <= ny_min <= 240:
            return "LDN"
        if 600 <= ny_min <= 660:
            return "NY_AM"
        if 840 <= ny_min <= 900:
            return "NY_PM"
        return None
    if window_mode == "ldn_nyam_90m":
        if 180 <= ny_min <= 270:
            return "LDN"
        if 570 <= ny_min <= 660:
            return "NY_AM"
        return None
    return None


def _get_recent_sb_fvgs(symbol: str, trig_tf: str, t_rec: dict[str, Any], i: int, side: str) -> tuple[SMCZone, ...]:
    ck = (symbol.upper(), trig_tf, i, side)
    if ck in _SB_FVG_CACHE:
        return _SB_FVG_CACHE[ck]
    lo_i = max(0, i - 14)
    highs = t_rec["highs"]
    lows = t_rec["lows"]
    closes = t_rec["closes"]
    dts_open = t_rec["dts_open"]
    zones: list[SMCZone] = []
    min_k = max(lo_i, i - 12)
    for k in range(min_k, i - 1):
        if side == "buy" and lows[k + 2] > highs[k]:
            lo_px, hi_px = float(highs[k]), float(lows[k + 2])
            if k + 3 <= i and (closes[k + 3 : i + 1] < lo_px).any():
                continue
            zones.append(SMCZone(lower=lo_px, upper=hi_px, side="buy", kind="fvg", formed_at=dts_open.iloc[k + 2]))
        elif side == "sell" and highs[k + 2] < lows[k]:
            lo_px, hi_px = float(highs[k + 2]), float(lows[k])
            if k + 3 <= i and (closes[k + 3 : i + 1] > hi_px).any():
                continue
            zones.append(SMCZone(lower=lo_px, upper=hi_px, side="sell", kind="fvg", formed_at=dts_open.iloc[k + 2]))
    res = tuple(zones)
    if len(_SB_FVG_CACHE) > 150000:
        _SB_FVG_CACHE.clear()
    _SB_FVG_CACHE[ck] = res
    return res


def backtest_silver_bullet_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    window_mode: str = "ldn_nyam_nypm_60m",
    entry_mode: str = "disp_fvg",
    raid_mode: str = "dol_target",
    one_bullet_per_window: bool = True,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    disp_mult: float = 0.45,
    min_fvg_atr: float = 0.10,
    buf_mult: float = 0.55,
    primary_rr: float = 1.60,
    max_chase: float = 2.0,
    max_mss_body: float = 1.65,
    raid_lookback_bars: int = 16,
    align_macro: bool = True,
    align_setup: bool = False,
    min_opposing_htf_ob_room_r: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
) -> list[btlp.SimTrade]:
    t_rec = _get_prepped_tf(symbol, trig_tf, frames, with_ny=True)
    s_rec = _get_prepped_tf(symbol, setup_tf, frames)
    m_rec = _get_prepped_tf(symbol, macro_tf, frames)
    t_df, s_df, m_df = t_rec["df"], s_rec["df"], m_rec["df"]
    if len(t_df) < 60 or len(s_df) < 20 or len(m_df) < 20:
        return []

    t_cls_ser, t_cls_list = t_rec["cls_ser"], t_rec["cls_list"]
    s_cls, m_cls = s_rec["cls_list"], m_rec["cls_list"]
    t_atr_arr, s_atr_arr = t_rec["atr"], s_rec["atr"]
    t_highs, t_lows = t_rec["highs"], t_rec["lows"]
    t_opens, t_closes = t_rec["opens"], t_rec["closes"]
    t_dts_open = t_rec["dts_open"]
    ny_mins, ny_ord, ny_wday = t_rec["ny_mins"], t_rec["ny_ord"], t_rec["ny_wday"]

    f15_sorted, f15_msc, f15_atr_msc, f15_atr_arr = _get_f15_bundle(symbol, frames, t_rec)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)
    sl_tp_ov = sl_tp_overrides if sl_tp_overrides is not None else default_sl_tp_overrides(symbol, trig_tf)

    i0 = max(96, int(t_cls_ser.searchsorted(start_utc)))
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    seen_zones: set[tuple[str, pd.Timestamp]] = set()
    used_windows: set[tuple[int, str]] = set()
    is_crypto = symbol.upper().startswith("BTC")
    bars_per_14h = max(24, int(pd.Timedelta(hours=14) / t_rec["dt"]))
    min_body_req = disp_mult if entry_mode == "disp_fvg" else min(0.25, disp_mult * 0.6)

    for i in range(i0, len(t_df)):
        if (not is_crypto) and int(ny_wday[i]) >= 5:
            continue
        kz = _in_sb_killzone(int(ny_mins[i]), window_mode)
        if kz is None:
            continue
        day_id = int(ny_ord[i])
        if one_bullet_per_window and (day_id, kz) in used_windows:
            continue
        bc = t_cls_list[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        last_o, last_c = float(t_opens[i]), float(t_closes[i])
        body_atr = abs(last_c - last_o) / cur_atr
        if body_atr < min_body_req or body_atr > max_mss_body:
            continue
        if btlp._in_rollover(bc):
            continue
        if live_cent_mode and btlp._check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue

        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 15 or idx_s < 15:
            continue
        mb = _cached_bias_at(symbol, macro_tf, m_df, idx_m, eff_macro_left)
        if align_macro and mb is None:
            continue
        if align_setup and mb is not None and _cached_bias_at(symbol, setup_tf, s_df, idx_s, swing_left) != mb:
            continue

        cand_sides = [mb] if (align_macro and mb is not None) else ["buy", "sell"]
        s_swings = _cached_swings_at(symbol, setup_tf, s_df, idx_s, swing_left)

        scan_lo = max(0, i - bars_per_14h)
        prior_session_hi: float | None = None
        prior_session_lo: float | None = None
        sub_ord = ny_ord[scan_lo : i + 1]
        sub_mins = ny_mins[scan_lo : i + 1]
        if kz == "LDN":
            comb = ((sub_ord == day_id) & (sub_mins < 180)) | ((sub_ord < day_id) & (sub_mins >= 1140))
        elif kz == "NY_AM":
            comb = (sub_ord == day_id) & (sub_mins >= 120) & (sub_mins < 570)
        else:
            comb = (sub_ord == day_id) & (sub_mins >= 510) & (sub_mins < 810)
        if comb.sum() >= 6:
            prior_session_hi = float(np.max(t_highs[scan_lo : i + 1][comb]))
            prior_session_lo = float(np.min(t_lows[scan_lo : i + 1][comb]))

        raid_lo_idx = max(0, i - raid_lookback_bars)
        recent_min_low = float(np.min(t_lows[raid_lo_idx : i + 1]))
        recent_max_high = float(np.max(t_highs[raid_lo_idx : i + 1]))
        cur_s_atr = float(s_atr_arr[idx_s - 1]) if math.isfinite(s_atr_arr[idx_s - 1]) and s_atr_arr[idx_s - 1] > 0 else cur_atr * 2.0

        chosen_zone: SMCZone | None = None
        for side in cand_sides:
            dir_ok = (last_c > last_o) if side == "buy" else (last_c < last_o)
            if not dir_ok:
                continue
            if raid_mode == "prior_raid":
                raided = False
                if side == "buy" and prior_session_lo is not None and recent_min_low < prior_session_lo and last_c > prior_session_lo:
                    raided = True
                elif side == "sell" and prior_session_hi is not None and recent_max_high > prior_session_hi and last_c < prior_session_hi:
                    raided = True
                if not raided and s_swings:
                    sw_kind = "low" if side == "buy" else "high"
                    rel_sw = [s for s in s_swings if s.kind == sw_kind]
                    if rel_sw:
                        lvl = float(rel_sw[-1].price)
                        if side == "buy" and recent_min_low < lvl and last_c > lvl:
                            raided = True
                        elif side == "sell" and recent_max_high > lvl and last_c < lvl:
                            raided = True
                if not raided:
                    continue
            elif raid_mode == "dol_target":
                has_dol = False
                min_room = 0.75 * cur_s_atr
                if side == "buy":
                    if prior_session_hi is not None and (prior_session_hi - last_c) >= min_room:
                        has_dol = True
                    elif any(s.kind == "high" and (s.price - last_c) >= min_room for s in s_swings):
                        has_dol = True
                else:
                    if prior_session_lo is not None and (last_c - prior_session_lo) >= min_room:
                        has_dol = True
                    elif any(s.kind == "low" and (last_c - s.price) >= min_room for s in s_swings):
                        has_dol = True
                if not has_dol:
                    continue

            raw_fvgs = _get_recent_sb_fvgs(symbol, trig_tf, t_rec, i, side)
            valid_fvgs = [fz for fz in raw_fvgs if (fz.upper - fz.lower) >= min_fvg_atr * cur_atr]
            if not valid_fvgs:
                continue
            cand_z = valid_fvgs[-1]

            if entry_mode == "disp_fvg":
                if not _fast_mss_check_at(t_rec, i, side, disp_mult, swing_left):
                    continue
            else:
                if t_dts_open.iloc[i] <= pd.Timestamp(cand_z.formed_at):
                    continue
                touched = (float(t_lows[i]) <= cand_z.upper and last_c >= cand_z.lower) if side == "buy" else (
                    float(t_highs[i]) >= cand_z.lower and last_c <= cand_z.upper
                )
                if not touched:
                    continue

            chase = (last_c - cand_z.upper) / cur_atr if side == "buy" else (cand_z.lower - last_c) / cur_atr
            if chase > max_chase:
                continue
            if (side, pd.Timestamp(cand_z.formed_at)) in seen_zones:
                continue
            chosen_zone = SMCZone(
                lower=cand_z.lower,
                upper=cand_z.upper,
                side=side,
                kind="ict_2022",
                formed_at=cand_z.formed_at,
            )
            break

        if chosen_zone is None:
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        entry, fill_msc, _ = stream.resolve_entry(chosen_zone.side, bc, last_c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol,
            flow_id,
            chosen_zone.side,
            entry,
            chosen_zone,
            t_sub,
            s_sub,
            m_sub,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            buf_mult=buf_mult,
            primary_rr=primary_rr,
            use_select_target=False,
            adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub,
            s_ctx,
            m_ctx,
            poi_kind="ict_2022",
            side=chosen_zone.side,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc,
            chosen_zone.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue

        seen_zones.add((chosen_zone.side, pd.Timestamp(chosen_zone.formed_at)))
        used_windows.add((day_id, kz))
        vol = btlp._estimate_position_volume(symbol, chosen_zone.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = btlp._opposing_macro_walls(symbol, chosen_zone.side, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol,
            stream,
            fill_msc,
            chosen_zone.side,
            entry,
            sl,
            tp,
            risk,
            vol,
            momentum_df=f15_sorted,
            momentum_close_msc=f15_msc,
            opposing_walls=opp_walls,
            news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol,
                flow_id=flow_id,
                entry_utc=bc,
                exit_utc=sim["exit_utc"],
                side=chosen_zone.side,
                entry=entry,
                sl=sl,
                final_sl=sim["final_sl"],
                tp=tp,
                final_tp=sim["final_tp"],
                exit_px=sim["exit_px"],
                risk=risk,
                volume=float(vol),
                outcome=sim["outcome"],
                r_mult=sim["r_mult"],
                note=f"silver_bullet_{kz.lower()}",
                lifecycle_note=sim["lifecycle_note"],
                tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def _cached_ote_zones_at(
    symbol: str,
    setup_tf: str,
    s_rec: dict[str, Any],
    idx_s: int,
    side: str,
    swing_left: int,
    min_leg_atr: float,
    ote_low_fib: float,
    ote_high_fib: float,
    include_ifvg: bool,
) -> tuple[SMCZone, ...]:
    ck = (
        symbol.upper(),
        setup_tf,
        int(idx_s),
        side,
        int(swing_left),
        round(float(min_leg_atr), 3),
        round(float(ote_low_fib), 3),
        round(float(ote_high_fib), 3),
        bool(include_ifvg),
    )
    if ck in _OTE_IDX_CACHE:
        return _OTE_IDX_CACHE[ck]

    lo_s = max(0, idx_s - 120)
    highs = s_rec["highs"][lo_s:idx_s]
    lows = s_rec["lows"][lo_s:idx_s]
    closes = s_rec["closes"][lo_s:idx_s]
    dts = s_rec["dts_open"].iloc[lo_s:idx_s].reset_index(drop=True)
    m = len(highs)
    if m < max(25, swing_left * 4 + 5):
        _OTE_IDX_CACHE[ck] = ()
        return ()

    cur_s_atr = float(s_rec["atr"][idx_s - 1])
    if not math.isfinite(cur_s_atr) or cur_s_atr <= 0:
        cur_s_atr = float(highs[-1] - lows[-1])
    if cur_s_atr <= 0:
        _OTE_IDX_CACHE[ck] = ()
        return ()

    sh_arr, sl_arr = _fast_array_swings(highs, lows, swing_left)
    rel_idx = sh_arr if side == "buy" else sl_arr
    opp_idx = sl_arr if side == "buy" else sh_arr
    if rel_idx.size == 0 or opp_idx.size == 0:
        _OTE_IDX_CACHE[ck] = ()
        return ()

    valid_legs: list[tuple[int, int, float, float]] = []
    for sh_i in rel_idx[-6:][::-1]:
        sh_i_int = int(sh_i)
        sh_px = float(highs[sh_i_int]) if side == "buy" else float(lows[sh_i_int])
        prior_opps = opp_idx[opp_idx < sh_i_int]
        if prior_opps.size == 0:
            continue
        prev_opp_i = int(prior_opps[-1])
        after_cl = closes[sh_i_int + 1 :]
        brk_hits = np.flatnonzero(after_cl > sh_px if side == "buy" else after_cl < sh_px)
        if brk_hits.size == 0:
            continue
        b_idx = sh_i_int + 1 + int(brk_hits[0])
        if b_idx >= m - 1:
            continue
        if side == "buy":
            orig_sub_idx = prev_opp_i + int(np.argmin(lows[prev_opp_i : b_idx + 1]))
            l0 = float(lows[orig_sub_idx])
            if (closes[b_idx + 1 :] < l0).any():
                continue
            peak_idx = b_idx + int(np.argmax(highs[b_idx:]))
            h1 = float(highs[peak_idx])
            if (h1 - l0) < min_leg_atr * cur_s_atr:
                continue
            valid_legs.append((orig_sub_idx, max(b_idx, peak_idx), l0, h1))
        else:
            orig_sub_idx = prev_opp_i + int(np.argmax(highs[prev_opp_i : b_idx + 1]))
            h0 = float(highs[orig_sub_idx])
            if (closes[b_idx + 1 :] > h0).any():
                continue
            trough_idx = b_idx + int(np.argmin(lows[b_idx:]))
            l1 = float(lows[trough_idx])
            if (h0 - l1) < min_leg_atr * cur_s_atr:
                continue
            valid_legs.append((orig_sub_idx, max(b_idx, trough_idx), h0, l1))
        if len(valid_legs) >= 2:
            break

    if not valid_legs:
        _OTE_IDX_CACHE[ck] = ()
        return ()

    s_sub = s_rec["df"].iloc[lo_s:idx_s].reset_index(drop=True)
    pois: list[SMCZone] = list(smc_st.find_order_blocks(s_sub, side, left=swing_left)) + list(smc_st.find_fvgs(s_sub, side))
    if include_ifvg:
        pois.extend(smc_st.find_inversion_fvgs(s_sub, side))

    time_to_idx = {pd.Timestamp(t): k_idx for k_idx, t in enumerate(dts)}
    out: list[SMCZone] = []
    for bos_origin_idx, bos_break_idx, anchor_origin_px, anchor_peak_px in valid_legs:
        span = abs(anchor_peak_px - anchor_origin_px)
        if side == "buy":
            ote_lo = anchor_peak_px - ote_high_fib * span
            ote_hi = anchor_peak_px - ote_low_fib * span
        else:
            ote_lo = anchor_peak_px + ote_low_fib * span
            ote_hi = anchor_peak_px + ote_high_fib * span

        origin_dt = dts.iloc[bos_origin_idx]
        for pz in pois:
            c_ts = pd.Timestamp(pz.effective_confirmed_at)
            c_ts = c_ts.tz_localize("UTC") if c_ts.tzinfo is None else c_ts.tz_convert("UTC")
            f_ts = pd.Timestamp(pz.formed_at)
            f_ts = f_ts.tz_localize("UTC") if f_ts.tzinfo is None else f_ts.tz_convert("UTC")
            if f_ts < origin_dt:
                continue
            c_idx = time_to_idx.get(c_ts, -1)
            if c_idx < 0:
                c_idx = int(dts.searchsorted(c_ts, side="right")) - 1
            if c_idx < 0 or c_idx >= m - 1:
                continue
            after_cl = closes[c_idx + 1 :]
            if (side == "buy" and (after_cl < pz.lower).any()) or (side == "sell" and (after_cl > pz.upper).any()):
                continue
            if pz.upper < ote_lo - 0.05 * cur_s_atr or pz.lower > ote_hi + 0.05 * cur_s_atr:
                continue
            ov_lo = max(ote_lo, pz.lower)
            ov_hi = min(ote_hi, pz.upper)
            if ov_hi <= ov_lo:
                z_lo, z_hi = ote_lo, ote_hi
            else:
                z_lo = min(ov_lo, pz.lower) if side == "buy" else ov_lo
                z_hi = ov_hi if side == "buy" else max(ov_hi, pz.upper)
                if side == "buy" and z_lo < anchor_origin_px:
                    z_lo = max(anchor_origin_px, ov_lo)
                elif side == "sell" and z_hi > anchor_origin_px:
                    z_hi = min(anchor_origin_px, ov_hi)
            if z_hi <= z_lo:
                continue
            conf_dt = max(c_ts, dts.iloc[bos_break_idx])
            out.append(
                SMCZone(
                    lower=float(z_lo),
                    upper=float(z_hi),
                    side=side,
                    kind="order_block",
                    formed_at=f_ts,
                    confirmed_at=conf_dt,
                )
            )
    out.sort(key=lambda z: pd.Timestamp(z.effective_confirmed_at))
    res = tuple(out)
    if len(_OTE_IDX_CACHE) > 120000:
        _OTE_IDX_CACHE.clear()
    _OTE_IDX_CACHE[ck] = res
    return res


def backtest_ote_confluence_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    min_leg_atr: float = 2.2,
    ote_low_fib: float = 0.618,
    ote_high_fib: float = 0.79,
    disp_mult: float = 0.50,
    buf_mult: float = 0.75,
    primary_rr: float = 1.70,
    max_chase: float = 1.8,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    retest_win: int = 12,
    zone_ttl_bars: int = 48,
    london_ny_only: bool = False,
    align_setup: bool = False,
    include_ifvg: bool = True,
    min_opposing_htf_ob_room_r: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
) -> list[btlp.SimTrade]:
    t_rec = _get_prepped_tf(symbol, trig_tf, frames)
    s_rec = _get_prepped_tf(symbol, setup_tf, frames)
    m_rec = _get_prepped_tf(symbol, macro_tf, frames)
    t_df, s_df, m_df = t_rec["df"], s_rec["df"], m_rec["df"]
    if len(t_df) < 40 or len(s_df) < 30 or len(m_df) < 20:
        return []

    t_cls_ser, t_cls_list = t_rec["cls_ser"], t_rec["cls_list"]
    s_cls, m_cls = s_rec["cls_list"], m_rec["cls_list"]
    t_atr_arr = t_rec["atr"]
    t_opens, t_closes = t_rec["opens"], t_rec["closes"]
    t_highs, t_lows = t_rec["highs"], t_rec["lows"]
    t_dts_ns = t_rec["dts_ns"]
    s_dt_ns = int(s_rec["dt"].value)
    zone_ttl_ns = s_dt_ns * int(zone_ttl_bars)

    f15_sorted, f15_msc, f15_atr_msc, f15_atr_arr = _get_f15_bundle(symbol, frames, t_rec)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)
    sl_tp_ov = sl_tp_overrides if sl_tp_overrides is not None else default_sl_tp_overrides(symbol, trig_tf)

    i0 = max(40, int(t_cls_ser.searchsorted(start_utc)))
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    used_zones: set[tuple[str, pd.Timestamp]] = set()

    for i in range(i0, len(t_df)):
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        last_o, last_c = float(t_opens[i]), float(t_closes[i])
        body_atr = abs(last_c - last_o) / cur_atr
        if body_atr < disp_mult or body_atr > max_mss_body:
            continue
        bc = t_cls_list[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if not btlp.in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=False,
            weekday_utc=int(bc.weekday()),
        ):
            continue
        if btlp._in_rollover(bc):
            continue
        if live_cent_mode and btlp._check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue

        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 15 or idx_s < 25:
            continue
        bias = _cached_bias_at(symbol, macro_tf, m_df, idx_m, eff_macro_left)
        if bias is None:
            continue
        if (bias == "buy" and last_c <= last_o) or (bias == "sell" and last_c >= last_o):
            continue
        if align_setup and _cached_bias_at(symbol, setup_tf, s_df, idx_s, swing_left) != bias:
            continue

        zones = _cached_ote_zones_at(
            symbol,
            setup_tf,
            s_rec,
            idx_s,
            bias,
            swing_left,
            min_leg_atr,
            ote_low_fib,
            ote_high_fib,
            include_ifvg,
        )
        if not zones:
            continue

        bar_open_ns = int(t_dts_ns[i])
        lo_t = max(0, i - 299)
        sub_ns = t_dts_ns[lo_t : i + 1]
        sub_cl = t_closes[lo_t : i + 1]

        alive: list[SMCZone] = []
        for cz in zones:
            if (cz.side, pd.Timestamp(cz.formed_at)) in used_zones:
                continue
            zr_ns = int(pd.Timestamp(cz.effective_confirmed_at).value) + s_dt_ns
            if zr_ns > bar_open_ns or (bar_open_ns - zr_ns) > zone_ttl_ns:
                continue
            k0 = int(np.searchsorted(sub_ns, zr_ns, side="left"))
            if k0 < len(sub_cl):
                tc = sub_cl[k0:]
                if (cz.side == "buy" and (tc < cz.lower).any()) or (cz.side == "sell" and (tc > cz.upper).any()):
                    continue
            alive.append(cz)
        if not alive:
            continue

        z = alive[-1]
        z_start_ns = int(pd.Timestamp(z.effective_confirmed_at).value) + s_dt_ns
        rw_lo_idx = max(0, i + 1 - retest_win)
        rw_ns = t_dts_ns[rw_lo_idx : i + 1]
        rw_lo = t_lows[rw_lo_idx : i + 1]
        rw_hi = t_highs[rw_lo_idx : i + 1]
        if not bool(((rw_ns >= z_start_ns) & (rw_lo <= z.upper) & (rw_hi >= z.lower)).any()):
            continue

        chase = (last_c - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_c) / cur_atr
        if chase > max_chase:
            continue
        if not _fast_mss_check_at(t_rec, i, z.side, disp_mult, swing_left):
            continue

        t_sub = t_df.iloc[lo_t : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        entry, fill_msc, _ = stream.resolve_entry(z.side, bc, last_c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol,
            flow_id,
            z.side,
            entry,
            z,
            t_sub,
            s_sub,
            m_sub,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            buf_mult=buf_mult,
            primary_rr=primary_rr,
            use_select_target=False,
            adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub,
            s_sub,
            m_ctx,
            poi_kind="smc_poi_stack",
            side=z.side,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc,
            z.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue

        used_zones.add((z.side, pd.Timestamp(z.formed_at)))
        vol = btlp._estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = btlp._opposing_macro_walls(symbol, z.side, s_sub.tail(80).reset_index(drop=True), at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol,
            stream,
            fill_msc,
            z.side,
            entry,
            sl,
            tp,
            risk,
            vol,
            momentum_df=f15_sorted,
            momentum_close_msc=f15_msc,
            opposing_walls=opp_walls,
            news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol,
                flow_id=flow_id,
                entry_utc=bc,
                exit_utc=sim["exit_utc"],
                side=z.side,
                entry=entry,
                sl=sl,
                final_sl=sim["final_sl"],
                tp=tp,
                final_tp=sim["final_tp"],
                exit_px=sim["exit_px"],
                risk=risk,
                volume=float(vol),
                outcome=sim["outcome"],
                r_mult=sim["r_mult"],
                note="ote_poi_confluence",
                lifecycle_note=sim["lifecycle_note"],
                tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def _detect_causal_smt_arrays(
    b_hi: np.ndarray,
    b_lo: np.ndarray,
    b_cl: np.ndarray,
    b_ns: np.ndarray,
    p_hi: np.ndarray,
    p_lo: np.ndarray,
    p_ns: np.ndarray,
    corr_sign: int,
    side: str,
    swing_left: int,
    recent_sweep_bars: int,
    allow_type_b: bool,
) -> tuple[bool, float, int]:
    m = len(b_hi)
    if m < 20 or len(p_hi) < 20:
        return False, 0.0, 0
    sh_arr, sl_arr = _fast_array_swings(b_hi, b_lo, swing_left)
    rec_start = max(2, m - recent_sweep_bars)
    sw_arr = sl_arr if side == "buy" else sh_arr
    cands = sw_arr[sw_arr < rec_start]
    if cands.size == 0:
        return False, 0.0, 0

    b_step_ns = int(b_ns[-1] - b_ns[-2]) if m >= 2 else int(900 * 1e9)
    for sw_i in cands[-3:][::-1]:
        sw_idx = int(sw_i)
        sw_px = float(b_lo[sw_idx]) if side == "buy" else float(b_hi[sw_idx])
        ref_ns = int(b_ns[sw_idx])
        lo_ns = ref_ns - 2 * b_step_ns
        hi_ns = min(ref_ns + 2 * b_step_ns, int(b_ns[rec_start - 1]))
        p_i0 = int(np.searchsorted(p_ns, lo_ns, side="left"))
        p_i1 = int(np.searchsorted(p_ns, hi_ns, side="right"))
        if p_i1 <= p_i0:
            continue
        p_rec_i0 = int(np.searchsorted(p_ns, int(b_ns[rec_start]), side="left"))
        if p_rec_i0 >= len(p_ns):
            continue

        if side == "buy":
            if sw_idx + 1 < rec_start and (b_cl[sw_idx + 1 : rec_start] < sw_px).any():
                continue
            b_rec_min = float(np.min(b_lo[rec_start:]))
            if corr_sign > 0:
                p_ref_lvl = float(np.min(p_lo[p_i0:p_i1]))
                p_rec_ext = float(np.min(p_lo[p_rec_i0:]))
                type_a = (b_rec_min < sw_px) and (b_cl[-1] > sw_px) and (p_rec_ext > p_ref_lvl)
                type_b = allow_type_b and (p_rec_ext < p_ref_lvl) and (b_rec_min > sw_px)
            else:
                p_ref_lvl = float(np.max(p_hi[p_i0:p_i1]))
                p_rec_ext = float(np.max(p_hi[p_rec_i0:]))
                type_a = (b_rec_min < sw_px) and (b_cl[-1] > sw_px) and (p_rec_ext < p_ref_lvl)
                type_b = allow_type_b and (p_rec_ext > p_ref_lvl) and (b_rec_min > sw_px)
            if type_a or type_b:
                return True, b_rec_min, ref_ns
        else:
            if sw_idx + 1 < rec_start and (b_cl[sw_idx + 1 : rec_start] > sw_px).any():
                continue
            b_rec_max = float(np.max(b_hi[rec_start:]))
            if corr_sign > 0:
                p_ref_lvl = float(np.max(p_hi[p_i0:p_i1]))
                p_rec_ext = float(np.max(p_hi[p_rec_i0:]))
                type_a = (b_rec_max > sw_px) and (b_cl[-1] < sw_px) and (p_rec_ext < p_ref_lvl)
                type_b = allow_type_b and (p_rec_ext > p_ref_lvl) and (b_rec_max < sw_px)
            else:
                p_ref_lvl = float(np.min(p_lo[p_i0:p_i1]))
                p_rec_ext = float(np.min(p_lo[p_rec_i0:]))
                type_a = (b_rec_max > sw_px) and (b_cl[-1] < sw_px) and (p_rec_ext > p_ref_lvl)
                type_b = allow_type_b and (p_rec_ext < p_ref_lvl) and (b_rec_max < sw_px)
            if type_a or type_b:
                return True, b_rec_max, ref_ns
    return False, 0.0, 0


def backtest_smt_divergence_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    peer_specs: list[tuple[str, pd.DataFrame, int]],
    stream: btlp.SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    smt_tf_level: str = "trigger",
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    recent_sweep_bars: int = 6,
    allow_type_b: bool = False,
    min_peers_confirmed: int = 1,
    disp_mult: float = 0.50,
    buf_mult: float = 0.65,
    primary_rr: float = 1.60,
    max_chase: float = 1.8,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    london_ny_only: bool = True,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_macro: bool = True,
    min_opposing_htf_ob_room_r: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
) -> list[btlp.SimTrade]:
    t_rec = _get_prepped_tf(symbol, trig_tf, frames)
    s_rec = _get_prepped_tf(symbol, setup_tf, frames)
    m_rec = _get_prepped_tf(symbol, macro_tf, frames)
    t_df, s_df, m_df = t_rec["df"], s_rec["df"], m_rec["df"]
    if len(t_df) < 50 or len(s_df) < 25 or len(m_df) < 20 or not peer_specs:
        return []

    t_cls_ser, t_cls_list = t_rec["cls_ser"], t_rec["cls_list"]
    s_cls, m_cls = s_rec["cls_list"], m_rec["cls_list"]
    t_atr_arr = t_rec["atr"]
    t_opens, t_closes = t_rec["opens"], t_rec["closes"]
    base_rec = t_rec if smt_tf_level == "trigger" else s_rec
    smt_dt = base_rec["dt"]

    prepared_peers: list[tuple[np.ndarray, np.ndarray, np.ndarray, list[pd.Timestamp], int]] = []
    for _, p_df, p_sign in peer_specs:
        if p_df is None or len(p_df) < 30:
            continue
        p_open_dt = pd.to_datetime(p_df["datetime"], utc=True)
        p_cls = (p_open_dt + smt_dt).tolist()
        prepared_peers.append(
            (
                p_df["high"].to_numpy(np.float64),
                p_df["low"].to_numpy(np.float64),
                p_open_dt.astype("int64").to_numpy(),
                p_cls,
                int(p_sign),
            )
        )
    if not prepared_peers:
        return []

    f15_sorted, f15_msc, f15_atr_msc, f15_atr_arr = _get_f15_bundle(symbol, frames, t_rec)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)
    sl_tp_ov = sl_tp_overrides if sl_tp_overrides is not None else default_sl_tp_overrides(symbol, trig_tf)

    i0 = max(60, int(t_cls_ser.searchsorted(start_utc)))
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    used_refs: set[tuple[str, int]] = set()
    win_len = 65 if smt_tf_level == "trigger" else 48

    for i in range(i0, len(t_df)):
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        last_o, last_c = float(t_opens[i]), float(t_closes[i])
        body_atr = abs(last_c - last_o) / cur_atr
        if body_atr < disp_mult or body_atr > max_mss_body:
            continue
        bc = t_cls_list[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if not btlp.in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=False,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if btlp._in_rollover(bc):
            continue
        if live_cent_mode and btlp._check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue

        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 15 or idx_s < 20:
            continue
        mb = _cached_bias_at(symbol, macro_tf, m_df, idx_m, eff_macro_left)
        if align_macro and mb is None:
            continue
        cand_sides = [mb] if (align_macro and mb is not None) else ["buy", "sell"]

        if smt_tf_level == "trigger":
            b_end = i + 1
            b_lo_i = max(0, b_end - 65)
        else:
            b_end = idx_s
            b_lo_i = max(0, b_end - 48)
        b_hi_w = base_rec["highs"][b_lo_i:b_end]
        b_lo_w = base_rec["lows"][b_lo_i:b_end]
        b_cl_w = base_rec["closes"][b_lo_i:b_end]
        b_ns_w = base_rec["dts_ns"][b_lo_i:b_end]

        matched_side: str | None = None
        sweep_ext_px = 0.0
        matched_ref_ns = 0

        for side in cand_sides:
            if (side == "buy" and last_c <= last_o) or (side == "sell" and last_c >= last_o):
                continue
            if not _fast_mss_check_at(t_rec, i, side, disp_mult, swing_left):
                continue

            hits = 0
            ext_px_acc = 0.0
            ref_ns_acc = 0
            for p_hi_arr, p_lo_arr, p_ns_arr, p_cls, p_sign in prepared_peers:
                p_idx = bisect.bisect_right(p_cls, bc)
                if p_idx < 25 or (bc - p_cls[p_idx - 1]) > smt_dt * 3:
                    continue
                p_lo_i = max(0, p_idx - win_len)
                ok, ext_px, r_ns = _detect_causal_smt_arrays(
                    b_hi_w,
                    b_lo_w,
                    b_cl_w,
                    b_ns_w,
                    p_hi_arr[p_lo_i:p_idx],
                    p_lo_arr[p_lo_i:p_idx],
                    p_ns_arr[p_lo_i:p_idx],
                    p_sign,
                    side,
                    swing_left,
                    recent_sweep_bars,
                    allow_type_b,
                )
                if ok and r_ns > 0:
                    hits += 1
                    ext_px_acc = ext_px
                    ref_ns_acc = r_ns
            if hits >= min_peers_confirmed and ref_ns_acc > 0:
                if (side, ref_ns_acc) in used_refs:
                    continue
                if abs(last_c - ext_px_acc) / cur_atr > max_chase + 1.0:
                    continue
                matched_side = side
                sweep_ext_px = ext_px_acc
                matched_ref_ns = ref_ns_acc
                break

        if matched_side is None or matched_ref_ns <= 0:
            continue

        matched_ref_ts = pd.Timestamp(matched_ref_ns, tz="UTC")
        z_lo = min(sweep_ext_px, last_c) if matched_side == "buy" else last_c
        z_hi = last_c if matched_side == "buy" else max(sweep_ext_px, last_c)
        smt_zone = SMCZone(
            lower=float(z_lo),
            upper=float(z_hi),
            side=matched_side,
            kind="sfp_sweep",
            formed_at=matched_ref_ts,
        )
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        entry, fill_msc, _ = stream.resolve_entry(matched_side, bc, last_c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol,
            flow_id,
            matched_side,
            entry,
            smt_zone,
            t_sub,
            s_sub,
            m_sub,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            buf_mult=buf_mult,
            primary_rr=primary_rr,
            use_select_target=False,
            adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub,
            s_ctx,
            m_ctx,
            poi_kind="sfp_sweep",
            side=matched_side,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc,
            matched_side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue

        used_refs.add((matched_side, matched_ref_ns))
        vol = btlp._estimate_position_volume(symbol, matched_side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = btlp._opposing_macro_walls(symbol, matched_side, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol,
            stream,
            fill_msc,
            matched_side,
            entry,
            sl,
            tp,
            risk,
            vol,
            momentum_df=f15_sorted,
            momentum_close_msc=f15_msc,
            opposing_walls=opp_walls,
            news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol,
                flow_id=flow_id,
                entry_utc=bc,
                exit_utc=sim["exit_utc"],
                side=matched_side,
                entry=entry,
                sl=sl,
                final_sl=sim["final_sl"],
                tp=tp,
                final_tp=sim["final_tp"],
                exit_px=sim["exit_px"],
                risk=risk,
                volume=float(vol),
                outcome=sim["outcome"],
                r_mult=sim["r_mult"],
                note="smt_divergence",
                lifecycle_note=sim["lifecycle_note"],
                tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def summarize_window(
    trades: list[btlp.SimTrade],
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    stream: btlp.SymbolPriceStream | None = None,
) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "mdd_r": 0.0,
            "tick_n": 0,
            "tick_cov_pct": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "h1_n": 0,
            "h1_r": 0.0,
            "h2_n": 0,
            "h2_r": 0.0,
            "sl_drift_status": "INSUFFICIENT_SAMPLE",
            "sl_drift_alert": False,
            "sl_pathologies": {},
        }
    gw = sum(float(t.r_mult) for t in closed if t.r_mult > 0)
    gl = -sum(float(t.r_mult) for t in closed if t.r_mult < 0)
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for t in closed:
        eq += float(t.r_mult)
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    wins = sum(1 for t in closed if float(t.r_mult) > 0.05)
    tick_n = sum(1 for t in closed if t.tick_exact)
    buys = [t for t in closed if t.side.lower() == "buy"]
    sells = [t for t in closed if t.side.lower() == "sell"]
    mid = start_utc + (end_utc - start_utc) / 2
    h1 = [t for t in closed if t.entry_utc < mid]
    h2 = [t for t in closed if t.entry_utc >= mid]
    dr = compute_rolling_sl_drift([{"exit_utc": t.exit_utc, "outcome": t.outcome} for t in closed])
    path_cnt: Counter[str] = Counter()
    if stream is not None:
        for t in closed:
            if t.outcome == "SL":
                ex = _compute_trade_excursion(
                    {
                        "side": t.side,
                        "entry_utc": t.entry_utc,
                        "exit_utc": t.exit_utc,
                        "entry": t.entry,
                        "sl": t.sl,
                        "risk": t.risk,
                        "outcome": t.outcome,
                    },
                    stream,
                )
                path_cnt[str(ex.get("sl_pathology") or "UNKNOWN")] += 1
    return {
        "n": n,
        "net_r": round(sum(float(t.r_mult) for t in closed), 2),
        "pf": pf,
        "wr_pct": round(wins / n * 100.0, 1),
        "mdd_r": round(mdd, 2),
        "tick_n": tick_n,
        "tick_cov_pct": round(tick_n / n * 100.0, 1),
        "buy_n": len(buys),
        "buy_r": round(sum(float(t.r_mult) for t in buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(float(t.r_mult) for t in sells), 2),
        "h1_n": len(h1),
        "h1_r": round(sum(float(t.r_mult) for t in h1), 2),
        "h2_n": len(h2),
        "h2_r": round(sum(float(t.r_mult) for t in h2), 2),
        "sl_drift_status": str(dr.get("drift_status", "")),
        "sl_drift_alert": bool(dr.get("alert", False)),
        "sl_pathologies": dict(path_cnt),
    }


def evaluate_multi_window(
    trades: list[btlp.SimTrade],
    stream: btlp.SymbolPriceStream | None = None,
    has_2025: bool = False,
) -> dict[str, dict[str, Any]]:
    res = {
        "full_1y_2026": summarize_window(trades, W_1Y_START, W_END, stream=stream),
        "blind_oos_h1_2026": summarize_window(trades, W_1Y_START, W_OOSH1_END, stream=None),
        "aug15_2026": summarize_window(trades, W_AUG15_START, W_END, stream=stream),
        "recent_45d": summarize_window(trades, W_45D_START, W_END, stream=None),
    }
    if has_2025:
        res["blind_oos_2025"] = summarize_window(trades, W_OOS25_START, W_OOS25_END, stream=None)
    return res


def compute_co_entry_overlap(
    cand_trades: list[btlp.SimTrade],
    ref_manifest_path: Path,
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    tol_minutes: int = 30,
) -> dict[str, float]:
    if not ref_manifest_path.exists():
        return {}
    cand = [t for t in cand_trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    if not cand:
        return {}
    raw = json.loads(ref_manifest_path.read_text(encoding="utf-8"))
    by_flow: dict[str, list[tuple[str, pd.Timestamp, pd.Timestamp]]] = {}
    for tr in raw.get("trades", []):
        fid = str(tr.get("flow_id", ""))
        e_ts = pd.to_datetime(tr.get("entry_utc"), utc=True)
        x_ts = pd.to_datetime(tr.get("exit_utc"), utc=True)
        if start_utc <= e_ts <= end_utc:
            by_flow.setdefault(fid, []).append((str(tr.get("side", "")).lower(), e_ts, x_ts))
    tol = pd.Timedelta(minutes=tol_minutes)
    overlaps: dict[str, float] = {}
    for fid, r_list in sorted(by_flow.items()):
        hit = 0
        for ct in cand:
            cs = ct.side.lower()
            if any(rs == cs and abs(ct.entry_utc - re_ts) <= tol for rs, re_ts, _ in r_list):
                hit += 1
        overlaps[fid] = round(hit / len(cand) * 100.0, 1)
    return overlaps


def compute_ablation_rejected_expectancy(
    unfiltered_trades: list[btlp.SimTrade],
    filtered_trades: list[btlp.SimTrade],
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    match_tol_minutes: int = 15,
) -> dict[str, Any]:
    u_list = [t for t in unfiltered_trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    f_list = [t for t in filtered_trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    tol = pd.Timedelta(minutes=match_tol_minutes)
    removed: list[btlp.SimTrade] = []
    for ut in u_list:
        matched = any(ft.side == ut.side and abs(ft.entry_utc - ut.entry_utc) <= tol for ft in f_list)
        if not matched:
            removed.append(ut)
    if not removed:
        return {"removed_n": 0, "saved_sl": 0, "clipped_win": 0, "rejected_net_r": 0.0, "rejected_exp_r": 0.0}
    saved_sl = sum(1 for t in removed if t.outcome == "SL" or float(t.r_mult) < 0)
    clipped_win = sum(1 for t in removed if float(t.r_mult) > 0.05)
    tot_r = sum(float(t.r_mult) for t in removed)
    return {
        "removed_n": len(removed),
        "saved_sl": saved_sl,
        "clipped_win": clipped_win,
        "rejected_net_r": round(tot_r, 2),
        "rejected_exp_r": round(tot_r / len(removed), 3),
    }


def save_candidate_manifest(
    path: Path,
    start_utc: pd.Timestamp,
    flow_id: str,
    meta: dict[str, Any],
    trades: list[btlp.SimTrade],
    end_utc: pd.Timestamp | None = None,
) -> Path:
    filtered = [
        t for t in trades if t.entry_utc >= start_utc and (end_utc is None or t.entry_utc <= end_utc)
    ]
    payload = {
        "schema_version": 1,
        "start_utc": start_utc.isoformat(),
        "candidate_meta": {"flow_id": flow_id, **meta},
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
            for t in filtered
        ],
    }
    atomic_write_json(path, payload)
    return path

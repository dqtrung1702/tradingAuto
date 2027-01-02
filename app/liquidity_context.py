
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import tempfile
import threading
import time
from typing import Any

import numpy as np
import pandas as pd

from .configs import (
    PRE_NEWS_SHIELD_MIN_PROFIT_R,
    get_plan_profile,
    resolve_symbol_currencies,
)
from .configs.risk_profiles import get_risk_profile
from .indicators import ema
from .smc_strategy import (
    LiquidityPool,
    find_fvgs,
    find_liquidity_pools,
    find_unbroken_order_blocks,
)
from .symbol_specs import CENT_SYMBOL_SPECS

logger = logging.getLogger(__name__)

ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
DEFAULT_MAP_PATH = ROOT_DIR / "data" / "daily_liquidity_map.json"

_CACHE_PATH: Path | None = None
_CACHE_MTIME: float = -1.0
_CACHE_DATA: dict[str, Any] = {}
_CACHE_LOCK = threading.RLock()
_MAP_WRITE_LOCK = threading.RLock()


class LiquidityMapReadError(RuntimeError):
    pass


def atomic_write_json(target: Path, data: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with _MAP_WRITE_LOCK:
        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=str(target.parent),
                prefix=f".{target.stem}.",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = fh.name
                json.dump(data, fh, indent=2, ensure_ascii=False)
                fh.flush()
                os.fsync(fh.fileno())
            for attempt in range(5):
                try:
                    os.replace(tmp_path, target)
                    tmp_path = None
                    break
                except (PermissionError, OSError):
                    if attempt == 4:
                        raise
                    time.sleep(0.02)
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass


def load_map_or_raise(map_path: Path | None = None) -> dict[str, Any]:
    target = Path(map_path) if map_path is not None else DEFAULT_MAP_PATH
    if not target.exists():
        return {}
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except Exception as exc:
        raise LiquidityMapReadError(f"Không đọc được {target.name}: {exc}") from exc
    if not isinstance(raw, dict):
        raise LiquidityMapReadError(f"Định dạng {target.name} không hợp lệ.")
    return raw


def symbol_currencies(symbol: str) -> set[str]:
    return resolve_symbol_currencies(symbol)


def _to_utc_dt(ts: datetime | pd.Timestamp | str | None) -> datetime | None:
    if ts is None or ts is pd.NaT:
        return None
    if isinstance(ts, pd.Timestamp):
        if pd.isna(ts):
            return None
        try:
            dt = ts.to_pydatetime()
        except Exception:
            return None
    elif isinstance(ts, str):
        s = ts.strip()
        if not s or s.lower() in ("nan", "nat", "none"):
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            return None
    elif isinstance(ts, datetime):
        if pd.isna(ts):
            return None
        dt = ts
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def load_liquidity_map(map_path: Path | None = None, *, force: bool = False) -> dict[str, Any]:
    global _CACHE_PATH, _CACHE_MTIME, _CACHE_DATA
    target = Path(map_path) if map_path is not None else DEFAULT_MAP_PATH
    with _CACHE_LOCK:
        try:
            if not target.exists():
                if _CACHE_PATH == target:
                    _CACHE_MTIME = -1.0
                    _CACHE_DATA = {}
                return {}
            mtime = os.path.getmtime(target)
            if not force and _CACHE_PATH == target and mtime == _CACHE_MTIME:
                return _CACHE_DATA
            raw = json.loads(target.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                if _CACHE_PATH == target and _CACHE_DATA:
                    return _CACHE_DATA
                return {}
            _CACHE_PATH = target
            _CACHE_MTIME = mtime
            _CACHE_DATA = raw
            logger.info("Đã nạp bản đồ thanh khoản & lịch tin tức từ %s (generated_at=%s)", target.name, raw.get("generated_at"))
            return raw
        except Exception as exc:
            logger.warning("Không đọc được %s: %s", target, exc)
            if _CACHE_PATH == target and _CACHE_DATA:
                return _CACHE_DATA
            return {}


def reset_liquidity_map_cache() -> None:
    global _CACHE_PATH, _CACHE_MTIME, _CACHE_DATA
    with _CACHE_LOCK:
        _CACHE_PATH = None
        _CACHE_MTIME = -1.0
        _CACHE_DATA = {}


def _find_symbol_entry(data: dict[str, Any], symbol: str) -> dict[str, Any]:
    symbols_map = data.get("symbols")
    if not isinstance(symbols_map, dict):
        return {}
    sym_up = symbol.strip().upper()
    for k, v in symbols_map.items():
        if k.strip().upper() == sym_up and isinstance(v, dict):
            return v
    return {}


def get_symbol_regime_volatility(
    symbol: str,
    *,
    current_price: float | None = None,
    map_path: Path | None = None,
) -> dict[str, float | None]:
    data = load_liquidity_map(map_path)
    entry = _find_symbol_entry(data, symbol)
    if not entry:
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}
    rv = entry.get("regime_volatility")
    if not isinstance(rv, dict):
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}
    try:
        med_v = float(rv["atr_15m_med"]) if rv.get("atr_15m_med") is not None else None
        p85_v = float(rv["atr_15m_p85"]) if rv.get("atr_15m_p85") is not None else None
        map_px = float(rv.get("last_price") or entry.get("last_price") or 0.0) or None
        sc_v = float(rv.get("regime_scale") or 1.0)
    except (TypeError, ValueError):
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}

    if (
        current_price is not None
        and math.isfinite(float(current_price))
        and float(current_price) > 0
        and map_px is not None
        and math.isfinite(float(map_px))
        and float(map_px) > 0
    ):
        ratio_px = float(current_price) / float(map_px)
        if ratio_px < 0.55 or ratio_px > 1.80:
            return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": map_px}
    return {
        "atr_15m_med": med_v if (med_v is not None and math.isfinite(med_v) and med_v > 0) else None,
        "atr_15m_p85": p85_v if (p85_v is not None and math.isfinite(p85_v) and p85_v > 0) else None,
        "regime_scale": sc_v if math.isfinite(sc_v) and sc_v > 0 else 1.0,
        "last_price": map_px if (map_px is not None and math.isfinite(map_px) and map_px > 0) else None,
    }


def get_symbol_regime_atr_15m(
    symbol: str,
    *,
    current_price: float | None = None,
    map_path: Path | None = None,
) -> float | None:
    return get_symbol_regime_volatility(
        symbol,
        current_price=current_price,
        map_path=map_path,
    ).get("atr_15m_med")


def _prepare_htf_intact_arrays(
    htf_frame: pd.DataFrame | None,
) -> tuple[np.ndarray | None, np.ndarray | None, bool]:
    if htf_frame is None or htf_frame.empty or "close" not in htf_frame.columns or len(htf_frame) <= 1:
        return None, None, True
    closes = pd.to_numeric(htf_frame["close"], errors="coerce").to_numpy(dtype=float)[:-1]
    if len(closes) == 0:
        return None, None, True
    if "datetime" not in htf_frame.columns:
        return closes, None, True
    try:
        dt_ser = pd.to_datetime(htf_frame["datetime"].iloc[:-1], utc=True, format="mixed", errors="coerce")
        valid_mask = dt_ser.notna().to_numpy(dtype=bool)
        if not bool(valid_mask.any()):
            return closes, None, True
        closes_valid = closes[valid_mask]
        dt_ns = dt_ser.loc[valid_mask].dt.as_unit("ns").astype("int64").to_numpy()
        is_sorted = bool(len(dt_ns) <= 1 or (dt_ns[:-1] <= dt_ns[1:]).all())
        return closes_valid, dt_ns, is_sorted
    except Exception:
        return closes, None, False


def _is_level_intact_prepared(
    price: float,
    side: str,
    formed_at: pd.Timestamp | None,
    prepared: tuple[np.ndarray | None, np.ndarray | None, bool],
) -> bool:
    closes, dt_ns, is_sorted = prepared
    if closes is None or len(closes) == 0:
        return True
    sub_closes = closes
    if formed_at is not None and dt_ns is not None:
        try:
            ref_ts = pd.Timestamp(formed_at)
            ref_ts = ref_ts.tz_localize("UTC") if ref_ts.tzinfo is None else ref_ts.tz_convert("UTC")
            ref_ns = int(ref_ts.as_unit("ns").value)
            if is_sorted:
                idx_after = int(np.searchsorted(dt_ns, ref_ns, side="right"))
                if idx_after >= len(closes):
                    return True
                sub_closes = closes[idx_after:]
            else:
                sub_closes = closes[dt_ns > ref_ns]
        except Exception as exc:
            logger.warning("Lỗi chuẩn hóa formed_at=%r khi xét intact HTF: %s", formed_at, exc)
            return True
    elif formed_at is not None and not is_sorted:
        return True
    if len(sub_closes) == 0:
        return True
    if side == "sell":
        return not bool((sub_closes > price).any())
    return not bool((sub_closes < price).any())


def _is_level_intact_on_frame(
    price: float,
    side: str,
    formed_at: pd.Timestamp | None,
    htf_frame: pd.DataFrame | None,
) -> bool:
    return _is_level_intact_prepared(price, side, formed_at, _prepare_htf_intact_arrays(htf_frame))


def get_external_liquidity_pools(
    symbol: str,
    *,
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
) -> list[LiquidityPool]:
    data = load_liquidity_map(map_path)
    entry = _find_symbol_entry(data, symbol)
    raw_levels = entry.get("key_levels")
    if not isinstance(raw_levels, list):
        return []

    prepared_htf = _prepare_htf_intact_arrays(htf_frame)
    pools: list[LiquidityPool] = []
    for item in raw_levels:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        try:
            price = float(item["price"])
            side = str(item["side"]).strip().lower()
            kind = str(item.get("kind", "htf_key")).strip().lower()
            if side not in ("buy", "sell") or not math.isfinite(price) or price <= 0:
                continue
            formed_dt = _to_utc_dt(item.get("formed_at"))
            formed_ts = pd.Timestamp(formed_dt) if formed_dt is not None else None
            is_pers = bool(item.get("persistent_sr")) or bool(item.get("manual")) or kind == "weekly_sr_anchor"
            if not is_pers:
                if not _is_level_intact_prepared(price, side, formed_ts, prepared_htf):
                    continue
            raw_score = item.get("base_score", 3.2)
            try:
                score = float(3.2 if raw_score is None or isinstance(raw_score, bool) else raw_score)
                if not math.isfinite(score):
                    score = 3.2
            except (TypeError, ValueError):
                score = 3.2
            raw_touches = item.get("touch_count", 1)
            try:
                touch_count = int(1 if raw_touches is None or isinstance(raw_touches, bool) else raw_touches)
            except (TypeError, ValueError):
                touch_count = 1
            source_tf = str(item.get("source_tf", "1d"))
            label = str(item.get("label") or f"{kind.upper()} ({price:g})")
            tags = (f"ext:{kind}", "persistent_sr") if is_pers else (f"ext:{kind}",)
            pools.append(
                LiquidityPool(
                    kind=kind,
                    price=price,
                    side=side,
                    formed_at=formed_ts,
                    touch_count=touch_count,
                    tolerance=0.0,
                    priority=1,
                    tier="major",
                    name=label,
                    score=score,
                    confluence_tags=tags,
                    source_tf=source_tf,
                )
            )
        except Exception:
            continue
    return pools


def _extract_scope_tags(raw: Any) -> tuple[set[str], bool]:
    if raw is None:
        return set(), False
    if isinstance(raw, str):
        if raw == "":
            return set(), False
        parts = [p.strip().upper() for p in raw.split(",") if p.strip()]
        return set(parts), (len(parts) == 0)
    if isinstance(raw, (list, tuple, set)):
        if len(raw) == 0:
            return set(), False
        tags = {x.strip().upper() for x in raw if isinstance(x, str) and x.strip()}
        return tags, (len(tags) == 0)
    return set(), True


def window_applies_to_symbol(win: dict[str, Any], sym_up: str, sym_ccys: set[str]) -> bool:
    excl_ccys, _ = _extract_scope_tags(win.get("exclude_currencies"))
    if excl_ccys and (sym_ccys & excl_ccys):
        return False
    ccys_multi, inv_multi = _extract_scope_tags(win.get("currencies"))
    ccys_single, inv_single = _extract_scope_tags(win.get("currency"))
    syms_target, inv_syms = _extract_scope_tags(win.get("symbols"))
    currencies = ccys_multi | ccys_single
    had_invalid = inv_multi or inv_single or inv_syms
    if "ALL" in currencies or "ALL" in syms_target:
        return True
    if not currencies and not syms_target:
        return not had_invalid
    return bool(sym_ccys & currencies) or (sym_up in syms_target)


def check_news_blackout(
    symbol: str,
    at_time: datetime | pd.Timestamp | str | None = None,
    *,
    map_path: Path | None = None,
) -> str | None:
    data = load_liquidity_map(map_path)
    windows = data.get("news_blackout_windows")
    if not isinstance(windows, list) or not windows:
        return None

    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)
    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    for win in windows:
        if not isinstance(win, dict):
            continue
        if win.get("enabled", True) is False:
            continue
        start_dt = _to_utc_dt(win.get("start_utc") or win.get("start"))
        end_dt = _to_utc_dt(win.get("end_utc") or win.get("end"))
        if start_dt is None or end_dt is None or not (start_dt <= ref <= end_dt):
            continue
        if window_applies_to_symbol(win, sym_up, sym_ccys):
            title = str(win.get("title") or win.get("label") or "High-Impact Macro Event").strip()
            return (
                f"News blackout active for {symbol}: {title} "
                f"({start_dt.strftime('%H:%M')}–{end_dt.strftime('%H:%M')} UTC)."
            )
    return None


def check_thin_liquidity_active(
    symbol: str,
    at_time: datetime | pd.Timestamp | str | None = None,
    *,
    map_path: Path | None = None,
) -> str | None:
    data = load_liquidity_map(map_path)
    windows = data.get("thin_liquidity_windows")
    if not isinstance(windows, list) or not windows:
        return None

    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)
    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    for win in windows:
        if not isinstance(win, dict):
            continue
        if win.get("enabled", True) is False:
            continue
        start_dt = _to_utc_dt(win.get("start_utc") or win.get("start"))
        end_dt = _to_utc_dt(win.get("end_utc") or win.get("end"))
        if start_dt is None or end_dt is None or not (start_dt <= ref <= end_dt):
            continue
        if window_applies_to_symbol(win, sym_up, sym_ccys):
            title = str(win.get("title") or win.get("label") or "Thin Liquidity Holiday").strip()
            return (
                f"Thin liquidity active for {symbol}: {title} "
                f"({start_dt.strftime('%H:%M')}–{end_dt.strftime('%H:%M')} UTC)."
            )
    return None


def get_effective_min_pool_score(
    symbol: str,
    price: float | None,
    at_time: datetime | pd.Timestamp | str | None = None,
    *,
    base_score: float | None = None,
    map_path: Path | None = None,
) -> tuple[float, str | None]:
    plan_prof = get_plan_profile(symbol)
    req = float(base_score) if base_score is not None else float(plan_prof.base_min_pool_score)
    reasons: list[str] = []
    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)

    if base_score is None and plan_prof.weekend_min_pool_score > req and ref.weekday() >= 5:
        req = float(plan_prof.weekend_min_pool_score)
        reasons.append("weekend_thin_book")

    data = load_liquidity_map(map_path)
    if not data:
        return req, (", ".join(reasons) if reasons else None)

    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    thin_windows = data.get("thin_liquidity_windows")
    if isinstance(thin_windows, list):
        for win in thin_windows:
            if not isinstance(win, dict):
                continue
            if win.get("enabled", True) is False:
                continue
            start_dt = _to_utc_dt(win.get("start_utc") or win.get("start"))
            end_dt = _to_utc_dt(win.get("end_utc") or win.get("end"))
            if start_dt is None or end_dt is None or not (start_dt <= ref <= end_dt):
                continue
            if window_applies_to_symbol(win, sym_up, sym_ccys):
                raw_sc = win.get("min_pool_score")
                try:
                    min_sc = float(3.5 if raw_sc is None else raw_sc)
                    if not math.isfinite(min_sc):
                        min_sc = 3.5
                except (TypeError, ValueError):
                    min_sc = 3.5
                if min_sc > req:
                    req = min_sc
                reasons.append(f"thin_liquidity:{win.get('title', 'holiday')}")

    price_f: float | None = None
    if price is not None and not isinstance(price, bool):
        try:
            cand_px = float(price)
            if math.isfinite(cand_px) and cand_px > 0:
                price_f = cand_px
        except (TypeError, ValueError):
            price_f = None
    if price_f is not None:
        entry = _find_symbol_entry(data, sym_up)
        avoid_zones = entry.get("avoid_zones")
        if isinstance(avoid_zones, list):
            for az in avoid_zones:
                if not isinstance(az, dict):
                    continue
                if az.get("enabled", True) is False:
                    continue
                try:
                    lo = float(az["lower"])
                    hi = float(az["upper"])
                    if math.isfinite(lo) and math.isfinite(hi) and lo <= price_f <= hi:
                        raw_az_sc = az.get("min_pool_score")
                        try:
                            min_sc = float(3.5 if raw_az_sc is None else raw_az_sc)
                            if not math.isfinite(min_sc):
                                min_sc = 3.5
                        except (TypeError, ValueError):
                            min_sc = 3.5
                        if min_sc > req:
                            req = min_sc
                        reasons.append(f"avoid_zone:[{lo:g}-{hi:g}]")
                        break
                except Exception:
                    continue

    return req, (", ".join(reasons) if reasons else None)


MAJOR_BARRIER_KINDS: frozenset[str] = frozenset(
    {"pdh", "pdl", "pwh", "pwl", "pmh", "pml", "d1_high", "d1_low"}
)
MACRO_WALL_KINDS: frozenset[str] = frozenset({"pmh", "pml"})
VALID_TP_MODES: frozenset[str] = frozenset({"legacy_rr", "tiered_clear_path_dol"})
EXEMPT_4H_OB_BLOCK_KINDS: frozenset[str] = frozenset(
    {"liq_breakout", "range_breakout", "v_reversal_breakout", "ote_confluence"}
)


@dataclass(frozen=True)
class TieredDOLParams:
    min_effective_rr: float = 1.22
    max_dol_rr_cap: float = 1.90
    outward_extra_rr: float = 0.28
    dol_front_run_atr: float = 0.11
    wall_front_pad_atr: float = 0.15
    inward_min_score: float = 2.50
    outward_min_score: float = 2.00
    hard_wall_min_rr: float = 0.85
    block_on_4h_ob_wall: bool = True


@dataclass(frozen=True)
class TieredDOLResult:
    target: Decimal | None
    effective_rr: float
    dol_tag: str
    rejected_gate: str | None = None


def snap_symbol_price(symbol: str, value: Decimal) -> Decimal:
    raw = CENT_SYMBOL_SPECS.get(symbol)
    if raw is None:
        sym_u = symbol.strip().upper()
        raw = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u), None)
    if raw is None:
        return value
    tick_sz = Decimal(str(raw["trade_tick_size"]))
    if tick_sz <= 0:
        return value
    return ((value / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)


def select_tiered_clear_path_dol_target(
    *,
    symbol: str,
    poi_kind: str,
    side: str,
    entry: float | Decimal,
    risk: float | Decimal,
    primary_rr: float,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame | None,
    macro_df: pd.DataFrame | None = None,
    htf_1h_df: pd.DataFrame | None = None,
    htf_4h_df: pd.DataFrame | None = None,
    swing_left: int = 2,
    eqh_tolerance_atr: float = 0.12,
    active_pools: list[LiquidityPool] | None = None,
    external_pools: list[LiquidityPool] | None = None,
    cur_atr: float,
    tp_floor_px: float = 0.0,
    tp_ceiling_px: float = 0.0,
    params: TieredDOLParams | None = None,
) -> TieredDOLResult:
    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return TieredDOLResult(None, 0.0, "", "invalid_side")
    entry_f = float(entry)
    risk_f = float(risk)
    primary_rr_f = float(primary_rr)
    if (
        not math.isfinite(entry_f)
        or not math.isfinite(risk_f)
        or risk_f <= 0
        or not math.isfinite(cur_atr)
        or cur_atr <= 0
        or not math.isfinite(primary_rr_f)
        or primary_rr_f <= 0
    ):
        return TieredDOLResult(None, 0.0, "", "invalid_risk_or_atr")
    if trig_df is None or trig_df.empty:
        return TieredDOLResult(None, 0.0, "", "empty_trigger_frame")
    if "high" not in trig_df.columns or "low" not in trig_df.columns:
        return TieredDOLResult(None, 0.0, "", "invalid_last_bar")

    eff_params = params if params is not None else TieredDOLParams()
    pools = (
        active_pools
        if active_pools is not None
        else find_liquidity_pools(
            frame_trigger=trig_df,
            setup_frame=setup_df,
            macro_frame=macro_df,
            swing_left=max(1, int(swing_left)),
            eqh_tolerance_atr=float(eqh_tolerance_atr),
            external_pools=external_pools,
        )
    )

    rp = get_risk_profile(symbol)
    cost_pad = float(rp.spread_cost) + float(rp.slippage_cost)
    front_pad = cost_pad + float(eff_params.dol_front_run_atr) * cur_atr
    wall_pad = cost_pad + float(eff_params.wall_front_pad_atr) * cur_atr

    min_req_rew = float(eff_params.min_effective_rr) * risk_f
    ref_rew = float(primary_rr) * risk_f
    if tp_floor_px > 0:
        ref_rew = max(float(tp_floor_px), ref_rew)
    if tp_ceiling_px > 0:
        ref_rew = min(float(tp_ceiling_px), ref_rew)
    ref_rew = max(ref_rew, min_req_rew)

    outward_cap_rr = min(float(eff_params.max_dol_rr_cap), float(primary_rr) + float(eff_params.outward_extra_rr))
    outward_max_rew = max(ref_rew, outward_cap_rr * risk_f)
    if tp_ceiling_px > 0:
        outward_max_rew = min(outward_max_rew, max(float(tp_ceiling_px) * 1.25, ref_rew))

    last_bar = trig_df.iloc[-1]
    last_hi = float(last_bar["high"])
    last_lo = float(last_bar["low"])
    if not (math.isfinite(last_hi) and math.isfinite(last_lo)):
        return TieredDOLResult(None, 0.0, "", "invalid_last_bar")

    opp_pool_side = "sell" if side_norm == "buy" else "buy"
    magnets: list[tuple[float, float, str, bool]] = []
    hard_walls: list[tuple[float, str]] = []
    major_barriers: list[tuple[float, str]] = []

    for p in pools:
        if p.side != opp_pool_side:
            continue
        px = float(p.price)
        if not math.isfinite(px) or px <= 0.0:
            continue
        if side_norm == "buy":
            if px <= entry_f + front_pad or last_hi >= px:
                continue
        else:
            if px >= entry_f - front_pad or last_lo <= px:
                continue
        pkind_l = str(p.kind).lower()
        is_maj_b = pkind_l in MAJOR_BARRIER_KINDS
        sc = float(p.score) if p.score > 0 else (2.5 if p.tier == "major" else (1.85 if p.tier == "internal" else 1.25))
        magnets.append((px, sc, pkind_l, is_maj_b))
        if pkind_l in MACRO_WALL_KINDS:
            hard_walls.append((px, f"macro_{pkind_l}"))
        if is_maj_b:
            major_barriers.append((px, pkind_l))

    pkind_norm = (poi_kind or "").strip().lower()

    if setup_df is not None and len(setup_df) >= 15:
        s_tail = setup_df.tail(60).reset_index(drop=True)
        opp_fvg_side = "sell" if side_norm == "buy" else "buy"
        s_closes = s_tail["close"].to_numpy(dtype=float)
        for fvg in find_fvgs(s_tail, opp_fvg_side):
            ce_px = 0.5 * (float(fvg.lower) + float(fvg.upper))
            if side_norm == "buy" and ce_px > entry_f + front_pad and last_hi < ce_px:
                if not bool((s_closes[-3:] > float(fvg.upper)).any()):
                    magnets.append((ce_px, 2.05, "setup_fvg_ce", False))
            elif side_norm == "sell" and ce_px < entry_f - front_pad and last_lo > ce_px:
                if not bool((s_closes[-3:] < float(fvg.lower)).any()):
                    magnets.append((ce_px, 2.05, "setup_fvg_ce", False))

        if pkind_norm == "range_mean_reversion" and len(setup_df) >= 22:
            s_e21 = float(ema(setup_df["close"].astype(float), 21).iloc[-1])
            if math.isfinite(s_e21):
                if (side_norm == "buy" and s_e21 > entry_f + front_pad) or (
                    side_norm == "sell" and s_e21 < entry_f - front_pad
                ):
                    magnets.append((s_e21, 2.80, "range_eq_ema21", False))

    ob_frames: list[tuple[str, pd.DataFrame]] = []
    if htf_4h_df is not None and len(htf_4h_df) >= 25:
        ob_frames.append(("4h", htf_4h_df))
    elif macro_df is not None and len(macro_df) >= 25:
        ob_frames.append(("macro", macro_df))
    if htf_1h_df is not None and len(htf_1h_df) >= 25:
        ob_frames.append(("1h", htf_1h_df))

    opp_ob_side = "sell" if side_norm == "buy" else "buy"
    exempt_4h_block = pkind_norm in EXEMPT_4H_OB_BLOCK_KINDS

    for lbl, df_ob in ob_frames:
        sub_ob = df_ob.tail(65).reset_index(drop=True)
        for ob_z in find_unbroken_order_blocks(sub_ob, opp_ob_side, left=2):
            prox_edge = float(ob_z.lower) if side_norm == "buy" else float(ob_z.upper)
            if (side_norm == "buy" and prox_edge > entry_f + wall_pad) or (
                side_norm == "sell" and prox_edge < entry_f - wall_pad
            ):
                is_4h = lbl in ("4h", "macro")
                magnets.append((prox_edge, 2.90 if is_4h else 2.40, f"opposing_{lbl}_ob", is_4h))
                if is_4h:
                    major_barriers.append((prox_edge, f"opposing_{lbl}_ob"))
                    if eff_params.block_on_4h_ob_wall and not exempt_4h_block:
                        hard_walls.append((prox_edge, f"opposing_{lbl}_ob"))

    if hard_walls:
        w_px, w_tag = min(hard_walls, key=lambda x: abs(x[0] - entry_f))
        w_rew = ((w_px - wall_pad) - entry_f) if side_norm == "buy" else (entry_f - (w_px + wall_pad))
        if w_rew < float(eff_params.hard_wall_min_rr) * risk_f:
            return TieredDOLResult(None, 0.0, "", f"blocked_by_{w_tag}")

    nearest_qual_barrier_tp: float | None = None
    nearest_qual_barrier_tag = ""
    if major_barriers:
        for b_px, b_tag in sorted(major_barriers, key=lambda x: abs(x[0] - entry_f)):
            b_tp = (b_px - wall_pad) if side_norm == "buy" else (b_px + wall_pad)
            b_rew = (b_tp - entry_f) if side_norm == "buy" else (entry_f - b_tp)
            if b_rew >= min_req_rew:
                nearest_qual_barrier_tp = b_tp
                nearest_qual_barrier_tag = b_tag
                break

    cluster_tol = 0.15 * cur_atr
    magnets_sorted = sorted(magnets, key=lambda x: abs(x[0] - entry_f))
    clustered: list[tuple[float, float, str, bool]] = []
    for px, sc, tag, is_mb in magnets_sorted:
        if not clustered:
            clustered.append((px, sc, tag, is_mb))
            continue
        prev_px, prev_sc, prev_tag, prev_mb = clustered[-1]
        if abs(px - prev_px) <= cluster_tol:
            best_tag = f"{tag}+conf" if sc > prev_sc else f"{prev_tag}+conf"
            clustered[-1] = (prev_px, prev_sc + 0.45 * sc, best_tag, prev_mb or is_mb)
        else:
            clustered.append((px, sc, tag, is_mb))

    inward_cands: list[tuple[float, float, str]] = []
    outward_cands: list[tuple[float, float, str]] = []

    for px, sc, tag, is_mb in clustered:
        pad = wall_pad if is_mb else front_pad
        tp_cand = (px - pad) if side_norm == "buy" else (px + pad)
        if nearest_qual_barrier_tp is not None:
            if (side_norm == "buy" and tp_cand > nearest_qual_barrier_tp) or (
                side_norm == "sell" and tp_cand < nearest_qual_barrier_tp
            ):
                tp_cand = nearest_qual_barrier_tp
                tag = f"barrier_cap_{nearest_qual_barrier_tag}"
        rew = (tp_cand - entry_f) if side_norm == "buy" else (entry_f - tp_cand)
        if rew < min_req_rew or rew > outward_max_rew:
            continue
        if rew < ref_rew - 0.05 * cur_atr:
            if is_mb or sc >= float(eff_params.inward_min_score):
                inward_cands.append((tp_cand, sc, tag))
        else:
            if is_mb or sc >= float(eff_params.outward_min_score):
                outward_cands.append((tp_cand, sc, tag))

    chosen_tp: float | None = None
    chosen_tag = ""

    if inward_cands:
        chosen_tp, _, chosen_tag = inward_cands[0]
    elif outward_cands:
        chosen_tp, _, chosen_tag = outward_cands[0]
    elif nearest_qual_barrier_tp is not None and abs(nearest_qual_barrier_tp - entry_f) <= outward_max_rew:
        chosen_tp = nearest_qual_barrier_tp
        chosen_tag = f"barrier_{nearest_qual_barrier_tag}"
    else:
        fallback_rew = ref_rew
        if nearest_qual_barrier_tp is not None:
            fallback_rew = min(fallback_rew, abs(nearest_qual_barrier_tp - entry_f))
        if fallback_rew >= min_req_rew:
            chosen_tp = (entry_f + fallback_rew) if side_norm == "buy" else (entry_f - fallback_rew)
            chosen_tag = "open_void_ref"

    if chosen_tp is None:
        return TieredDOLResult(None, 0.0, "", "insufficient_dol_rr")

    target_d = snap_symbol_price(symbol, Decimal(str(round(chosen_tp, 6))))
    entry_d = Decimal(str(entry))
    risk_d = Decimal(str(risk))
    final_rew_d = (target_d - entry_d) if side_norm == "buy" else (entry_d - target_d)
    final_rew = float(final_rew_d)
    if final_rew + 1e-9 < min_req_rew:
        return TieredDOLResult(None, 0.0, "", "insufficient_dol_rr_after_snap")
    eff_rr = float(final_rew_d / risk_d) if risk_d > 0 else 0.0
    return TieredDOLResult(target_d, eff_rr, chosen_tag, None)


def adjust_tp_for_htf_barriers(
    symbol: str,
    side: str,
    entry: Decimal,
    planned_tp: Decimal,
    atr_val: float,
    *,
    min_reward: Decimal | None = None,
    front_run_atr_mult: float = 0.15,
    magnet_atr_mult: float = 0.25,
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
    external_pools: list[LiquidityPool] | None = None,
) -> Decimal:
    if atr_val is None:
        return planned_tp
    try:
        atr_f = float(atr_val)
    except (TypeError, ValueError):
        return planned_tp
    if not math.isfinite(atr_f) or atr_f <= 0:
        return planned_tp
    if not (entry.is_finite() and planned_tp.is_finite()):
        return planned_tp
    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return planned_tp

    pools = (
        external_pools
        if external_pools is not None
        else get_external_liquidity_pools(symbol, htf_frame=htf_frame, map_path=map_path)
    )
    if not pools:
        return planned_tp

    opp_pool_side = "sell" if side_norm == "buy" else "buy"
    barriers: list[Decimal] = []
    for p in pools:
        if p.side != opp_pool_side:
            continue
        if str(p.kind).lower() not in MAJOR_BARRIER_KINDS:
            continue
        try:
            b_px = Decimal(str(p.price))
            if b_px.is_finite() and b_px > Decimal("0"):
                barriers.append(b_px)
        except Exception:
            continue

    if not barriers:
        return planned_tp

    front_pad = Decimal(str(round(float(atr_val) * front_run_atr_mult, 5)))
    magnet_pad = Decimal(str(round(float(atr_val) * magnet_atr_mult, 5)))

    if side_norm == "buy":
        if planned_tp <= entry:
            return planned_tp
        relevant = [b for b in barriers if entry < b <= planned_tp + magnet_pad]
        if not relevant:
            return planned_tp
        nearest_wall = min(relevant)
        candidate_tp = nearest_wall - front_pad
        if candidate_tp <= entry:
            return planned_tp
        if min_reward is not None and (candidate_tp - entry) < min_reward:
            return planned_tp
        return candidate_tp

    if planned_tp >= entry:
        return planned_tp
    relevant = [b for b in barriers if planned_tp - magnet_pad <= b < entry]
    if not relevant:
        return planned_tp
    nearest_wall = max(relevant)
    candidate_tp = nearest_wall + front_pad
    if candidate_tp >= entry:
        return planned_tp
    if min_reward is not None and (entry - candidate_tp) < min_reward:
        return planned_tp
    return candidate_tp


def check_htf_wall_room_gate(
    symbol: str,
    side: str,
    entry: Decimal,
    risk: Decimal,
    *,
    min_room_rr: Decimal = Decimal("0.6"),
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
    external_pools: list[LiquidityPool] | None = None,
) -> str | None:
    if not (entry.is_finite() and risk.is_finite()) or risk <= Decimal("0"):
        return None
    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return None
    pools = (
        external_pools
        if external_pools is not None
        else get_external_liquidity_pools(symbol, htf_frame=htf_frame, map_path=map_path)
    )
    if not pools:
        return None

    opp_pool_side = "sell" if side_norm == "buy" else "buy"
    min_dist = risk * min_room_rr
    closest_wall: tuple[Decimal, LiquidityPool] | None = None

    for p in pools:
        if p.side != opp_pool_side or str(p.kind).lower() not in MACRO_WALL_KINDS:
            continue
        try:
            wall_px = Decimal(str(p.price))
            if not wall_px.is_finite() or wall_px <= Decimal("0"):
                continue
        except Exception:
            continue
        dist = (wall_px - entry) if side_norm == "buy" else (entry - wall_px)
        if Decimal("0") < dist < min_dist:
            if closest_wall is None or dist < closest_wall[0]:
                closest_wall = (dist, p)

    if closest_wall is None:
        return None
    dist_val, wall = closest_wall
    room_r = float(dist_val / risk)
    return (
        f"HTF wall room too tight for {symbol} {side_norm.upper()}: "
        f"{wall.name} at {wall.price:g} leaves only {room_r:.2f}R (< {float(min_room_rr):.1f}R)."
    )


def check_pre_news_shield(
    symbol: str,
    side: str,
    entry: Decimal,
    current_sl: Decimal,
    current_price: Decimal,
    initial_risk: Decimal | None,
    be_offset: Decimal,
    *,
    min_favorable_rr: Decimal = PRE_NEWS_SHIELD_MIN_PROFIT_R,
    at_time: datetime | pd.Timestamp | str | None = None,
    map_path: Path | None = None,
) -> tuple[bool, Decimal | None, str | None]:
    news_reason = check_news_blackout(symbol, at_time, map_path=map_path)
    if not news_reason:
        return False, None, None


    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return False, None, None


    if not (entry.is_finite() and current_sl.is_finite() and current_price.is_finite() and be_offset.is_finite()):
        return False, None, None
    if initial_risk is not None and not initial_risk.is_finite():
        return False, None, None
    eff_risk = initial_risk if (initial_risk is not None and initial_risk > Decimal("0")) else abs(entry - current_sl)
    if eff_risk <= Decimal("0"):
        return False, None, None


    if side_norm == "buy":
        if current_sl >= entry:
            return False, None, None

        favorable = current_price - entry
        new_sl = entry + be_offset
        if favorable >= eff_risk * min_favorable_rr and current_price > new_sl:
            return True, new_sl, news_reason
    else:
        if current_sl <= entry:
            return False, None, None

        favorable = entry - current_price
        new_sl = entry - be_offset
        if favorable >= eff_risk * min_favorable_rr and current_price < new_sl:
            return True, new_sl, news_reason

    return False, None, None


def merge_preserving_manual_plan(
    existing_map: dict[str, Any] | None,
    fresh_auto_map: dict[str, Any],
    *,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    if not existing_map or not isinstance(existing_map, dict):
        return fresh_auto_map

    ref_now = _to_utc_dt(now_utc) or datetime.now(timezone.utc)
    merged = json.loads(json.dumps(fresh_auto_map))

    for win_key in ("news_blackout_windows", "thin_liquidity_windows"):
        old_wins = existing_map.get(win_key) or []
        new_wins = list(merged.get(win_key) or [])

        def _win_start_sig(w_obj: dict[str, Any]) -> str:
            raw_st = w_obj.get("start_utc") if w_obj.get("start_utc") is not None else w_obj.get("start")
            dt_st = _to_utc_dt(raw_st)
            if dt_st is not None:
                return dt_st.strftime("%Y-%m-%dT%H:%M")
            return str(raw_st or "").strip()[:16]

        seen_sigs = {
            (str(w.get("title", "")).strip().lower(), _win_start_sig(w))
            for w in new_wins if isinstance(w, dict)
        }
        for ow in old_wins:
            if not isinstance(ow, dict) or not ow.get("manual"):
                continue
            end_dt = _to_utc_dt(ow.get("end_utc") or ow.get("end"))
            if end_dt is not None and end_dt < ref_now:
                continue
            sig = (str(ow.get("title", "")).strip().lower(), _win_start_sig(ow))
            if sig not in seen_sigs:
                new_wins.append(ow)
                seen_sigs.add(sig)
        new_wins.sort(key=lambda x: _win_start_sig(x) if isinstance(x, dict) else str(x))
        merged[win_key] = new_wins

    old_syms = existing_map.get("symbols") or {}
    new_syms = merged.setdefault("symbols", {})
    if isinstance(old_syms, dict) and isinstance(new_syms, dict):
        for sym, old_entry in old_syms.items():
            if not isinstance(old_entry, dict):
                continue
            target_sym = sym
            for k in new_syms:
                if k.strip().upper() == sym.strip().upper():
                    target_sym = k
                    break
            new_entry = new_syms.setdefault(target_sym, {
                "symbol": target_sym,
                "key_levels": [],
                "avoid_zones": [],
            })

            def _safe_kl_px(raw_px: Any) -> float | None:
                if raw_px is None or isinstance(raw_px, bool):
                    return None
                try:
                    v = float(raw_px)
                except (TypeError, ValueError):
                    return None
                return round(v, 5) if math.isfinite(v) else None

            hidden_raw = old_entry.get("hidden_auto_keys") or []
            hidden_trimmed = [
                h for h in hidden_raw
                if isinstance(h, dict) and _safe_kl_px(h.get("price")) is not None
            ][-60:]
            hidden_set = {
                (str(h.get("kind", "")).lower(), _safe_kl_px(h.get("price")))
                for h in hidden_trimmed
            }
            if hidden_trimmed:
                new_entry["hidden_auto_keys"] = hidden_trimmed

            fresh_wk_dts = [
                _to_utc_dt(kl.get("formed_at"))
                for kl in (new_entry.get("key_levels") or [])
                if isinstance(kl, dict) and str(kl.get("kind", "")).lower() == "weekly_sr_anchor"
            ]
            latest_wk_dt = max((d for d in fresh_wk_dts if d is not None), default=None)

            auto_kls = [
                kl for kl in (new_entry.get("key_levels") or [])
                if isinstance(kl, dict)
                and _safe_kl_px(kl.get("price")) is not None
                and (str(kl.get("kind", "")).lower(), _safe_kl_px(kl.get("price"))) not in hidden_set
            ]
            manual_kls = []
            for kl in (old_entry.get("key_levels") or []):
                if not isinstance(kl, dict) or not kl.get("manual"):
                    continue
                if _safe_kl_px(kl.get("price")) is None:
                    continue
                if str(kl.get("kind", "")).lower() == "weekly_sr_anchor" and str(kl.get("source_tf", "")) != "manual" and latest_wk_dt is not None:
                    old_dt = _to_utc_dt(kl.get("formed_at"))
                    if old_dt is not None and old_dt < latest_wk_dt:
                        continue
                manual_kls.append(kl)
            manual_prices = {(str(m.get("side", "")).lower(), _safe_kl_px(m.get("price"))) for m in manual_kls}
            dedup_auto = [
                kl for kl in auto_kls
                if (str(kl.get("side", "")).lower(), _safe_kl_px(kl.get("price"))) not in manual_prices
            ]
            new_entry["key_levels"] = manual_kls + dedup_auto

            manual_az = [
                az for az in (old_entry.get("avoid_zones") or [])
                if isinstance(az, dict) and az.get("manual")
            ]
            auto_az = [
                az for az in (new_entry.get("avoid_zones") or [])
                if isinstance(az, dict) and not az.get("manual")
            ]
            new_entry["avoid_zones"] = manual_az + auto_az

    return merged




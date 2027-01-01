
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tuning_common import (
    DEFAULT_WINDOW_DAYS,
    LIVE_SYMBOLS,
    OHLCV_DIR,
    ROOT,
    clean_symbol,
    load_live_params,
    load_specialized_flow_configs,
    specialized_flow_window_days,
    timeframe_minutes,
    to_utc,
)

WARMUP_BARS = 400


def warmup_bars_for(tf: str) -> int:
    per_day = 24 * 60 / timeframe_minutes(tf)
    return max(WARMUP_BARS, int(per_day * 7))


def bars_needed(tf: str, days: int) -> int:
    per_day = 24 * 60 / timeframe_minutes(tf)
    return int(per_day * (days + 2)) + warmup_bars_for(tf)


def coverage_row(df: pd.DataFrame, days: int, tf_min: int) -> dict:
    if df.empty:
        return {"bars": 0, "win_bars": 0, "trading_days": 0.0, "first": None, "last": None, "span_days": 0.0, "max_gap_h": 0.0}
    dt = df["datetime"]
    last = dt.iloc[-1]
    win_df = df[dt >= last - pd.Timedelta(days=days)]
    gaps = win_df["datetime"].diff().dt.total_seconds().div(3600).dropna()
    return {
        "bars": len(df),
        "win_bars": len(win_df),
        "trading_days": round(len(win_df) * tf_min / 1440.0, 2),
        "first": dt.iloc[0],
        "last": last,
        "span_days": round((last - dt.iloc[0]).total_seconds() / 86400, 2),
        "max_gap_h": round(float(gaps.max()), 1) if not gaps.empty else 0.0,
    }


def _resample_fallback_frame(base_df: pd.DataFrame | None, target_tf: str) -> pd.DataFrame | None:
    if base_df is None or base_df.empty or "datetime" not in base_df.columns:
        return None
    norm = to_utc(base_df).set_index("datetime")
    agg: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
    for col in ("volume", "volume_real", "tick_count"):
        if col in norm.columns:
            agg[col] = "sum"
    try:
        return norm.resample(target_tf).agg(agg).dropna(subset=["close"]).reset_index()
    except Exception:
        return None


def backfill_symbol(feed, store, symbol: str, days: int, live_store=None) -> dict[str, dict]:
    from app.configs import get_symbol_profile

    params = load_live_params(symbol)
    sprof = get_symbol_profile(symbol)
    result: dict[str, dict] = {}
    m1_cached: pd.DataFrame | None = None
    m1_loaded = False
    roles_active: list[str] = []
    if sprof is None or bool(sprof.enable_luong_1):
        roles_active.extend(["trigger_tf", "setup_tf", "macro_tf"])
    if sprof is None or bool(sprof.enable_luong_2):
        roles_active.extend(["l2_trigger_tf", "l2_setup_tf", "l2_macro_tf"])
    tf_list: list[str] = []
    tf_days_map: dict[str, int] = {}
    for role in roles_active:
        tf_val = params.get(role)
        if tf_val:
            if tf_val not in tf_list:
                tf_list.append(tf_val)
            tf_days_map[tf_val] = max(tf_days_map.get(tf_val, 0), int(days))
    try:
        for cfg in load_specialized_flow_configs(symbol):
            if cfg.enabled:
                fl_days = specialized_flow_window_days(cfg.trigger_tf, days)
                req_tfs = [cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf]
                if getattr(cfg, "min_opposing_htf_ob_room_r", None) or getattr(cfg, "tp_mode", "legacy_rr") != "legacy_rr":
                    req_tfs.extend(["1h", "4h"])
                if cfg.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") and getattr(cfg, "htf_bias_tf", None):
                    req_tfs.append(str(cfg.htf_bias_tf))
                if cfg.poi_kind == "range_mean_reversion" and getattr(cfg, "d1_trend_align_adx", None) is not None:
                    req_tfs.append("1d")
                for tf_e in req_tfs:
                    tf_e = str(tf_e).strip()
                    if tf_e:
                        if tf_e not in tf_list:
                            tf_list.append(tf_e)
                        tf_days_map[tf_e] = max(tf_days_map.get(tf_e, 0), int(fl_days))
    except Exception as exc:
        print(
            f"[ERROR] [{symbol}] Không nạp được cấu hình luồng chuyên biệt khi backfill timeframe: {exc}",
            file=sys.stderr,
        )
        raise
    if "15min" not in tf_list:
        tf_list.append("15min")
    tf_days_map["15min"] = max(tf_days_map.get("15min", 0), max(int(days), 26))
    for tf in tf_list:
        tf_min = timeframe_minutes(tf)
        eff_days = tf_days_map.get(tf, days)
        key = clean_symbol(symbol)
        old = store.load_frame(tf, key)
        live_df = live_store.load_frame(tf, key) if live_store is not None else None
        fresh = None
        feed_err: Exception | None = None
        if feed is not None:
            try:
                fresh = feed.fetch_rates(symbol, tf, count=bars_needed(tf, eff_days))
            except Exception as exc:
                feed_err = exc
                if (old is None or old.empty) and (live_df is None or live_df.empty) and live_store is None:
                    raise
                print(f"  [i] {symbol} {tf}: bỏ qua MT5 IPC ({exc}), dùng nến từ data/ohlcv + tuning cache.")
        synth_df = None
        if fresh is None and live_store is not None and tf_min > 1:
            if not m1_loaded:
                m1_cached = live_store.load_frame("1min", key)
                m1_loaded = True
            synth_df = _resample_fallback_frame(m1_cached, tf)
        parts = [to_utc(x) for x in (synth_df, old, live_df, fresh) if x is not None and not x.empty]
        if not parts:
            if feed_err is not None:
                raise feed_err
            result[tf] = coverage_row(pd.DataFrame(), eff_days, tf_min)
            continue
        merged = to_utc(pd.concat(parts, ignore_index=True))
        now_utc = pd.Timestamp.now(tz="UTC")
        closed_only = merged[merged["datetime"] + pd.Timedelta(minutes=tf_min) <= now_utc]
        if closed_only.empty:
            result[tf] = coverage_row(pd.DataFrame(), eff_days, tf_min)
            continue
        merged = closed_only.reset_index(drop=True)
        keep_from = merged["datetime"].iloc[-1] - pd.Timedelta(days=eff_days + 2) - pd.Timedelta(
            minutes=tf_min * warmup_bars_for(tf)
        )
        merged = merged[merged["datetime"] >= keep_from].reset_index(drop=True)
        store.save_frame(tf, key, merged)
        result[tf] = coverage_row(merged, eff_days, tf_min)
    return result


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Backfill OHLCV 2 tuần cho tinh chỉnh tham số Swing Intraday.")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS, help="Cửa sổ đánh giá theo ngày lịch (mặc định 14 = 2 tuần).")
    parser.add_argument("--symbols", type=str, default=",".join(LIVE_SYMBOLS))
    args = parser.parse_args()
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1
    symbols: list[str] = []
    seen_syms: set[str] = set()
    for raw_s in args.symbols.split(","):
        s = raw_s.strip()
        if s and s.upper() not in seen_syms:
            seen_syms.add(s.upper())
            symbols.append(s)
    if not symbols:
        print("[!] Danh sách --symbols rỗng.", file=sys.stderr)
        return 1

    from app.config import get_settings
    from app.market_data import MT5Feed
    from app.ohlcv_store import ParquetOHLCVStore

    settings = get_settings()
    feed = MT5Feed(settings)
    OHLCV_DIR.mkdir(parents=True, exist_ok=True)
    store = ParquetOHLCVStore(str(OHLCV_DIR))
    live_ohlcv_path = Path(settings.ohlcv_dir)
    if not live_ohlcv_path.is_absolute():
        live_ohlcv_path = ROOT / live_ohlcv_path
    live_store = ParquetOHLCVStore(str(live_ohlcv_path))

    print(f"=== TUNING BACKFILL (window={args.days}d + warmup) ===")
    failed_symbols: list[str] = []
    try:
        for symbol in symbols:
            try:
                cov = backfill_symbol(feed, store, symbol, args.days, live_store=live_store)
            except Exception as exc:
                print(f"[!] {symbol}: lỗi backfill: {exc}")
                failed_symbols.append(symbol)
                continue
            for tf, c in cov.items():
                print(
                    f"{symbol:8s} {tf:6s} total={c['bars']:5d} win_{args.days}d={c['win_bars']:4d} "
                    f"(~{c['trading_days']:4.2f}d giao dịch) max_gap={c['max_gap_h']:5.1f}h last={c['last']}"
                )
    finally:
        feed.close()
    if failed_symbols:
        print(f"[!] Backfill thất bại cho: {failed_symbols} — trả mã lỗi để pipeline dừng fail-closed.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

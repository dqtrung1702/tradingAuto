from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from app.configs.symbol_profiles import get_symbol_profile
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import (
    TIMEFRAMES,
    detect_poi_zones_by_kind,
    in_session_window,
    session_window_label,
)
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import determine_structure_bias


def read_db_positions(db_path_str: str) -> dict:
    p = Path(db_path_str)
    if not p.exists():
        return {"exists": False, "open": 0, "recent_closed": []}
    conn = sqlite3.connect(f"file:{p.resolve().as_posix()}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        tbl = "paper_positions" if "paper_positions" in tables else ("positions" if "positions" in tables else None)
        if not tbl:
            return {"exists": True, "open": 0, "recent_closed": []}
        open_rows = [dict(r) for r in conn.execute(f"SELECT * FROM {tbl} WHERE status='OPEN'").fetchall()]
        closed_rows = [
            dict(r)
            for r in conn.execute(
                f"SELECT * FROM {tbl} WHERE status!='OPEN' ORDER BY id DESC LIMIT 3"
            ).fetchall()
        ]
        return {"exists": True, "open": len(open_rows), "open_rows": open_rows, "recent_closed": closed_rows}
    finally:
        conn.close()


def main() -> None:
    now_utc = datetime.now(timezone.utc)
    print(f"NOW_UTC: {now_utc.isoformat()} | HOUR_UTC={now_utc.hour}")

    snap = resolve_effective_config_snapshot()
    print(f"Config degraded: {snap.degraded} | reasons={snap.degraded_reasons}")

    store = ParquetOHLCVStore(Path("data/ohlcv"))

    liq_map = {}
    if Path("data/daily_liquidity_map.json").exists():
        liq_map = json.loads(Path("data/daily_liquidity_map.json").read_text(encoding="utf-8"))

    print("\n=== CORE LIVE FLOWS (L1/L2) ===")
    core_symbols = ("BTCUSDc", "XAUUSDc", "EURUSDc", "GBPUSDc", "USDJPYc", "USOILc", "USTECc")
    for sym in core_symbols:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        if prof.l1_live_mode:
            in_sess = in_session_window(now_utc.hour, london_ny_only=prof.l1_london_ny_only)
            sess_lbl = session_window_label(london_ny_only=prof.l1_london_ny_only)
            print(
                f"CORE L1 | {sym:8s} | live=True | in_session_now={in_sess} ({sess_lbl}) | "
                f"align={prof.l1_align_setup} | ob_only={prof.l1_ob_only}"
            )
        if prof.l2_live_mode:
            in_sess = in_session_window(now_utc.hour, london_ny_only=prof.l2_london_ny_only)
            sess_lbl = session_window_label(london_ny_only=prof.l2_london_ny_only)
            print(
                f"CORE L2 | {sym:8s} | live=True | in_session_now={in_sess} ({sess_lbl}) | "
                f"tf={prof.l2_trigger_tf}/{prof.l2_setup_tf}/{prof.l2_macro_tf} | counter={prof.allow_l2_counter_setup} | min_score={prof.l2_default_min_pool_score}"
            )

    print("\n=== EXPERIMENTAL FLOWS (EFFECTIVE CONFIG) ===")
    live_exp = []
    for fc in snap.flows:
        c = fc.config
        if not c.enabled or not c.live_mode:
            continue
        in_sess = in_session_window(
            now_utc.hour,
            london_ny_only=c.london_ny_only,
            session_start_utc=c.session_start_utc,
            session_end_utc=c.session_end_utc,
        )
        sess_lbl = session_window_label(
            london_ny_only=c.london_ny_only,
            session_start_utc=c.session_start_utc,
            session_end_utc=c.session_end_utc,
        )
        db_info = read_db_positions(c.db_path)
        live_exp.append((c, in_sess, sess_lbl, db_info))
        print(
            f"{c.flow_id:4s} | {c.symbol:8s} | kind={c.poi_kind:20s} | tf={c.trigger_tf}/{c.setup_tf}/{c.macro_tf:4s} | "
            f"in_sess={str(in_sess):5s} ({sess_lbl}) | open={db_info['open']} | align={c.align_setup_bias}"
        )

    print("\n=== SYMBOL MARKET CONTEXT & LATEST OHLCV ===")
    symbols_needed = sorted({c.symbol for c, _, _, _ in live_exp} | {s for s in core_symbols if (p := get_symbol_profile(s)) and (p.l1_live_mode or p.l2_live_mode)})
    frames_cache: dict[tuple[str, str], pd.DataFrame] = {}

    for sym in symbols_needed:
        s_map = liq_map.get("symbols", {}).get(sym, {})
        last_p = s_map.get("last_price")
        vol = s_map.get("regime_volatility")
        dr = s_map.get("dealing_range_4h") or {}
        df_1h = store.load_frame("1h", sym)
        df_4h = store.load_frame("4h", sym)
        df_15m = store.load_frame("15min", sym)
        df_5m = store.load_frame("5min", sym)
        frames_cache[(sym, "1h")] = df_1h
        frames_cache[(sym, "4h")] = df_4h
        frames_cache[(sym, "15min")] = df_15m
        frames_cache[(sym, "5min")] = df_5m

        last_5m_ts = str(df_5m["datetime"].iloc[-1]) if not df_5m.empty else "EMPTY"
        last_5m_c = float(df_5m["close"].iloc[-1]) if not df_5m.empty else None
        last_1h_ts = str(df_1h["datetime"].iloc[-1]) if not df_1h.empty else "EMPTY"
        b1h = determine_structure_bias(df_1h.tail(80).reset_index(drop=True)) if len(df_1h) >= 30 else "n/a"
        b4h = determine_structure_bias(df_4h.tail(80).reset_index(drop=True)) if len(df_4h) >= 30 else "n/a"
        b15m = determine_structure_bias(df_15m.tail(80).reset_index(drop=True)) if len(df_15m) >= 30 else "n/a"
        print(
            f"{sym:8s} | last_5m={last_5m_ts} (C={last_5m_c}) | last_1h={last_1h_ts} | "
            f"bias(15m/1h/4h)={b15m}/{b1h}/{b4h} | map_price={last_p} | vol={vol} | 4h_zone={dr.get('zone')}"
        )

    print("\n=== DETAILED READINESS FOR FLOWS OPEN IN MORNING SESSION (00:xx UTC) ===")
    for c, in_sess, sess_lbl, db_info in live_exp:
        if not in_sess:
            continue
        sym = c.symbol
        for tf in (c.trigger_tf, c.setup_tf, c.macro_tf):
            if (sym, tf) not in frames_cache:
                frames_cache[(sym, tf)] = store.load_frame(tf, sym)
        trig_df = frames_cache[(sym, c.trigger_tf)]
        setup_df = frames_cache[(sym, c.setup_tf)]
        macro_df = frames_cache[(sym, c.macro_tf)]

        if trig_df.empty or setup_df.empty or macro_df.empty:
            print(f"{c.flow_id:4s} ({sym}): MISSING DATA")
            continue

        latest_ts = pd.to_datetime(trig_df["datetime"].iloc[-1], utc=True)
        last_c = float(trig_df["close"].iloc[-1])
        macro_left = int(c.macro_swing_left) if c.macro_swing_left is not None else int(c.swing_left)
        macro_bias = determine_structure_bias(macro_df.tail(80).reset_index(drop=True), left=macro_left)
        setup_bias = determine_structure_bias(setup_df.tail(80).reset_index(drop=True), left=c.swing_left)

        align_ok = (not c.align_setup_bias) or (setup_bias == macro_bias)
        status_note = []
        if db_info["open"] > 0:
            status_note.append(f"OPEN_POS={db_info['open']}")
        if macro_bias == "neutral":
            status_note.append("MACRO_NEUTRAL")
        if not align_ok:
            status_note.append(f"WAIT_ALIGN(setup={setup_bias} != macro={macro_bias})")

        if c.poi_kind in ("sfp_sweep", "liq_breakout", "liq_flip_retest", "breaker_ob", "strong_ob", "fvg", "ob_fvg"):
            if macro_bias != "neutral" and align_ok:
                zones = detect_poi_zones_by_kind(setup_df, macro_bias, c.poi_kind, left=c.swing_left)
                setup_delta = TIMEFRAMES.get(c.setup_tf, pd.Timedelta(minutes=45))
                zone_ttl = setup_delta * max(1, int(c.zone_ttl_bars))
                valid_zones = [
                    z for z in zones
                    if pd.Timestamp(z.formed_at) + setup_delta <= latest_ts
                    and (latest_ts - (pd.Timestamp(z.formed_at) + setup_delta)) <= zone_ttl
                ]
                status_note.append(f"zones_total={len(zones)}, valid_ttl={len(valid_zones)}")
                if valid_zones:
                    z = valid_zones[-1]
                    dist = 0.0 if (z.lower <= last_c <= z.upper) else min(abs(last_c - z.lower), abs(last_c - z.upper))
                    status_note.append(f"latest_zone={z.side}[{z.lower:.2f}..{z.upper:.2f}] dist={dist:.2f}")
        elif c.poi_kind == "ema_pullback":
            e21 = float(setup_df["close"].ewm(span=21, adjust=False).mean().iloc[-1])
            status_note.append(f"setup_E21={e21:.2f} (C={last_c:.2f}, diff={last_c - e21:+.2f})")
        elif c.poi_kind == "range_breakout":
            lb = int(c.breakout_lookback)
            hi = float(trig_df["high"].iloc[-lb - 1 : -1].max())
            lo = float(trig_df["low"].iloc[-lb - 1 : -1].min())
            status_note.append(f"range({lb})=[{lo:.2f}..{hi:.2f}] C={last_c:.2f}")
        elif c.poi_kind == "range_mean_reversion":
            lb = int(c.breakout_lookback)
            hi = float(setup_df["high"].iloc[-lb:].max())
            lo = float(setup_df["low"].iloc[-lb:].min())
            status_note.append(f"setup_range({lb})=[{lo:.2f}..{hi:.2f}] C={last_c:.2f}")

        print(
            f"{c.flow_id:4s} | {sym:8s} | {c.poi_kind:20s} | last_bar={latest_ts.strftime('%m-%d %H:%M')} | "
            f"bias(S/M)={setup_bias}/{macro_bias} | " + " | ".join(status_note)
        )


if __name__ == "__main__":
    main()

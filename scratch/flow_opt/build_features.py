import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import determine_structure_bias, find_order_blocks
from backtest_live_parity import _ensure_tf_frame

TF_DELTA = {"1h": pd.Timedelta(hours=1), "4h": pd.Timedelta(hours=4)}


def load_frames(store, tstore, sym):
    frames = {}
    for tf in ("1min", "3min", "5min", "9min", "15min", "45min", "1h", "3h", "4h"):
        a = store.load_frame(tf, sym)
        b = tstore.load_frame(tf, sym)
        parts = [x.assign(datetime=pd.to_datetime(x["datetime"], format="ISO8601", utc=True)) for x in (b, a) if not x.empty]
        frames[tf] = pd.concat(parts, ignore_index=True).drop_duplicates("datetime", keep="last").sort_values("datetime").reset_index(drop=True) if parts else pd.DataFrame()
    out = {}
    for tf in ("1h", "4h"):
        df = _ensure_tf_frame(frames, tf).copy()
        df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
        df = df.sort_values("datetime").reset_index(drop=True)
        df["close_ts"] = df["datetime"] + TF_DELTA[tf]
        out[tf] = df
    return out["1h"], out["4h"]


def main():
    src = Path(sys.argv[1])
    out = Path(sys.argv[2])
    d = json.loads(src.read_text(encoding="utf-8"))
    df = pd.DataFrame(d["trades_enriched"])
    df["entry_utc"] = pd.to_datetime(df["entry_utc"], utc=True)
    s = get_settings()
    store = ParquetOHLCVStore(str(ROOT / s.ohlcv_dir))
    tstore = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    frames = {}
    for sym in df["symbol"].unique():
        f1, f4 = load_frames(store, tstore, sym)
        print(sym, f1["datetime"].iloc[0], f4["datetime"].iloc[0], len(f1), len(f4))
        f1["atr"] = atr(f1, 14)
        f1["e21"] = f1["close"].astype(float).ewm(span=21, adjust=False).mean()
        frames[sym] = (f1, f4)
    rows = []
    for r in df.itertuples(index=False):
        f1, f4 = frames[r.symbol]
        ts = r.entry_utc
        side = str(r.side)
        entry = float(r.entry)
        risk = max(float(r.risk), 1e-9)
        i1 = int(f1["close_ts"].searchsorted(ts, side="right")) - 1
        i4 = int(f4["close_ts"].searchsorted(ts, side="right")) - 1
        rec = {"ob_room_r": np.nan, "pd_pos": np.nan, "stretch_1h": np.nan, "macro4h": "none", "setup1h": "none"}
        if i1 >= 60 and i4 >= 30:
            sub1 = f1.iloc[max(0, i1 - 60): i1 + 1].reset_index(drop=True)
            sub4 = f4.iloc[max(0, i4 - 60): i4 + 1].reset_index(drop=True)
            opp = "buy" if side == "sell" else "sell"
            room = np.inf
            for sub in (sub1, sub4):
                for z in find_order_blocks(sub, opp, left=2):
                    edge = float(z.upper) if side == "sell" else float(z.lower)
                    dist = (entry - edge) if side == "sell" else (edge - entry)
                    if dist > 0:
                        room = min(room, dist / risk)
            rec["ob_room_r"] = room
            win = f1.iloc[max(0, i1 - 47): i1 + 1]
            hi = float(win["high"].max())
            lo = float(win["low"].min())
            if hi > lo:
                rec["pd_pos"] = (entry - lo) / (hi - lo) if side == "buy" else (hi - entry) / (hi - lo)
            a1 = float(f1["atr"].iloc[i1])
            if a1 > 0:
                st = (entry - float(f1["e21"].iloc[i1])) / a1
                rec["stretch_1h"] = st if side == "buy" else -st
            mb = determine_structure_bias(f4.iloc[max(0, i4 - 80): i4 + 1].reset_index(drop=True), left=2)
            sb = determine_structure_bias(f1.iloc[max(0, i1 - 80): i1 + 1].reset_index(drop=True), left=2)
            rec["macro4h"] = "none" if mb is None else ("with" if mb == side else "counter")
            rec["setup1h"] = "none" if sb is None else ("with" if sb == side else "counter")
        rows.append(rec)
    feat = pd.concat([df.reset_index(drop=True), pd.DataFrame(rows)], axis=1)
    feat.to_json(out, orient="records", date_format="iso", force_ascii=False)
    print(f"saved {len(feat)} rows -> {out}")


if __name__ == "__main__":
    main()

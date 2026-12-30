from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import get_risk_profile, get_symbol_profile
from app.experimental_flows import (
    DEFAULT_BTC_FLOWS,
    _load_legacy_json_flow_overrides,
    read_db_flow_overrides_readonly,
    resolve_effective_flow_configs,
)
from app.vector_core import load_merged_symbol_tensors


def main() -> None:
    code_m = {c.flow_id: asdict(c) for c in DEFAULT_BTC_FLOWS}
    seed_m = {k: v for k, v in _load_legacy_json_flow_overrides(ROOT).items() if k.startswith("B")}
    db_m = {
        k: v
        for k, v in read_db_flow_overrides_readonly(ROOT / "data" / "paper_trading.sqlite3").items()
        if k.startswith("B")
    }
    eff_m = {c.flow_id: asdict(c) for c in resolve_effective_flow_configs() if c.symbol == "BTCUSDc"}

    conn = sqlite3.connect(f"file:{(ROOT / 'data' / 'paper_trading.sqlite3').resolve().as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM paper_symbol_auto_state WHERE UPPER(symbol) = 'BTCUSDC'").fetchone()
    auto_row = dict(row) if row is not None else {}
    exp_rows = conn.execute(
        "SELECT flow_id, updated_at_msc FROM experimental_flow_configs WHERE flow_id LIKE 'B%' ORDER BY flow_id"
    ).fetchall()
    exp_ts = {str(r["flow_id"]): r["updated_at_msc"] for r in exp_rows}
    conn.close()

    out: dict[str, dict[str, dict[str, object]]] = {}
    for fid in [f"B{i}" for i in range(1, 12)]:
        c, s, d, e = code_m[fid], seed_m.get(fid, {}), db_m.get(fid, {}), eff_m[fid]
        diffs: dict[str, dict[str, object]] = {}
        for k in sorted(c.keys()):
            cv, sv, dv, ev = c[k], s.get(k, "<MISSING>"), d.get(k, "<NONE>"), e[k]
            if not (cv == sv == ev) or (k in d and dv != sv):
                diffs[k] = {"code": cv, "seed": sv, "sqlite": dv, "effective": ev}
        out[fid] = diffs

    prof = get_symbol_profile("BTCUSDc")
    rp = get_risk_profile("BTCUSDc")
    import pandas as pd

    t_map, _, st = load_merged_symbol_tensors(
        "BTCUSDc",
        ["1min", "3min", "5min", "15min", "1h", "4h", "1d"],
        pd.Timestamp("2025-01-01T00:00:00Z"),
        main_ohlcv_dir=ROOT / "data" / "ohlcv",
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        parquet_ticks_dir=ROOT / "data" / "parquet_ticks",
        spread_cost=float(rp.spread_cost),
        slippage_cost=float(rp.slippage_cost),
    )
    ohlcv_span = {
        tf: {
            "bars": int(len(t.open_msc)),
            "start": pd.Timestamp(int(t.open_msc[0]), unit="ms", tz="UTC").isoformat() if len(t.open_msc) else None,
            "end": pd.Timestamp(int(t.close_msc[-1]), unit="ms", tz="UTC").isoformat() if len(t.close_msc) else None,
        }
        for tf, t in t_map.items()
    }
    tick_span = {
        "ticks": int(len(st.tick_msc)),
        "start": pd.Timestamp(int(st.tick_msc[0]), unit="ms", tz="UTC").isoformat() if len(st.tick_msc) else None,
        "end": pd.Timestamp(int(st.tick_msc[-1]), unit="ms", tz="UTC").isoformat() if len(st.tick_msc) else None,
    }

    print(
        json.dumps(
            {
                "field_diffs": out,
                "exp_updated_at_msc": exp_ts,
                "btc_auto_state": auto_row,
                "symbol_profile_b1": asdict(prof) if prof else None,
                "ohlcv_span": ohlcv_span,
                "tick_span": tick_span,
            },
            indent=2,
            ensure_ascii=False,
            default=str,
        )
    )


if __name__ == "__main__":
    main()

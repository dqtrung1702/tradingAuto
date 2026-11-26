#!/usr/bin/env python3
"""Script cập nhật bộ tham số SMC (Timeframes, Displacement, SL Buffer, Swing Left) cho bot giao dịch."""

import argparse
import json
import logging
import sys
import urllib.error
import urllib.request
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

# Thêm thư mục gốc vào PYTHONPATH
BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from app.config import get_settings
from app.paper_store import PaperStore

logger = logging.getLogger("update_smc_params")


def update_params(
    symbol: str,
    trigger_tf: str | None = None,
    setup_tf: str | None = None,
    macro_tf: str | None = None,
    displacement_mult: float | None = None,
    buffer_atr_mult: float | None = None,
    swing_left: int | None = None,
    max_penetration_atr: float | None = None,
    min_wick_body_ratio: float | None = None,
    eqh_tolerance_atr: float | None = None,
    db_path: Path | None = None,
    api_url: str = "http://127.0.0.1:8000",
    log_cooldown: bool = True,
) -> dict:
    settings = get_settings()
    store = PaperStore(db_path or Path(settings.paper_db_path))
    store.initialize()

    state = store.get_auto_state(symbol)
    old_state = {
        "trigger_tf": state.trigger_tf,
        "setup_tf": state.setup_tf,
        "macro_tf": state.macro_tf,
        "displacement_mult": state.displacement_mult,
        "buffer_atr_mult": state.buffer_atr_mult,
        "swing_left": state.swing_left,
        "max_penetration_atr": getattr(state, "max_penetration_atr", 1.0),
        "min_wick_body_ratio": getattr(state, "min_wick_body_ratio", 1.2),
        "eqh_tolerance_atr": getattr(state, "eqh_tolerance_atr", 0.12),
    }

    updates = {}
    if trigger_tf:
        updates["trigger_tf"] = str(trigger_tf).strip()
    if setup_tf:
        updates["setup_tf"] = str(setup_tf).strip()
    if macro_tf:
        updates["macro_tf"] = str(macro_tf).strip()
    if displacement_mult is not None:
        updates["displacement_mult"] = round(float(displacement_mult), 2)
    if buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = round(float(buffer_atr_mult), 2)
    if swing_left is not None:
        updates["swing_left"] = int(swing_left)
    if max_penetration_atr is not None:
        updates["max_penetration_atr"] = round(float(max_penetration_atr), 2)
    if min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = round(float(min_wick_body_ratio), 2)
    if eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = round(float(eqh_tolerance_atr), 3)

    if updates:
        next_trig = updates.get("trigger_tf", state.trigger_tf)
        next_setup = updates.get("setup_tf", state.setup_tf)
        next_macro = updates.get("macro_tf", state.macro_tf)
        tf_changed = (
            next_trig != state.trigger_tf
            or next_setup != state.setup_tf
            or next_macro != state.macro_tf
        )
        if tf_changed:
            from app.smc_auto import TIMEFRAME_PRESETS
            matched_preset = "custom"
            for p_name, p_cfg in TIMEFRAME_PRESETS.items():
                if (
                    p_name != "custom"
                    and p_cfg["trigger"] == next_trig
                    and p_cfg["setup"] == next_setup
                    and p_cfg["macro"] == next_macro
                ):
                    matched_preset = p_name
                    break
            updates["timeframe_preset"] = matched_preset
            updates["setup_json"] = None
        state = replace(state, **updates)

    # 1. Lưu trực tiếp vào Database SQLite
    store.save_auto_state(state, symbol=symbol)

    new_state = {
        "trigger_tf": state.trigger_tf,
        "setup_tf": state.setup_tf,
        "macro_tf": state.macro_tf,
        "displacement_mult": state.displacement_mult,
        "buffer_atr_mult": state.buffer_atr_mult,
        "swing_left": state.swing_left,
        "max_penetration_atr": state.max_penetration_atr,
        "min_wick_body_ratio": state.min_wick_body_ratio,
        "eqh_tolerance_atr": state.eqh_tolerance_atr,
    }

    # 2. Đồng bộ qua HTTP API nếu server FastAPI đang chạy live
    api_synced = False
    api_message = ""
    try:
        req_data = {
            "symbol": symbol,
            "trigger_tf": new_state["trigger_tf"],
            "setup_tf": new_state["setup_tf"],
            "macro_tf": new_state["macro_tf"],
            "displacement_mult": new_state["displacement_mult"],
            "buffer_atr_mult": new_state["buffer_atr_mult"],
            "swing_left": new_state["swing_left"],
            "max_penetration_atr": new_state["max_penetration_atr"],
            "min_wick_body_ratio": new_state["min_wick_body_ratio"],
            "eqh_tolerance_atr": new_state["eqh_tolerance_atr"],
        }
        url = f"{api_url.rstrip('/')}/api/paper/auto/timeframes"
        req = urllib.request.Request(
            url,
            data=json.dumps(req_data).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            if resp.status in (200, 201):
                api_synced = True
                api_message = "Đã đồng bộ trực tiếp vào bộ nhớ Live Engine."
    except urllib.error.HTTPError as he:
        try:
            err_body = json.loads(he.read().decode("utf-8"))
            detail = err_body.get("detail", str(he))
        except Exception:
            detail = str(he)
        api_synced = False
        api_message = f"Live Engine báo bận/từ chối ({detail}). Đã lưu vào DB để áp dụng khi đóng vị thế hoặc restart."
    except Exception as e:
        api_synced = False
        api_message = "Không kết nối được server Live (đã lưu vào DB, sẽ tự nhận khi khởi động app)."

    # 3. Ghi lịch sử thay đổi tham số vào data/tuning/param_changes.jsonl (phục vụ kiểm tra cooldown 3 ngày)
    if log_cooldown:
        try:
            changes_path = BASE_DIR / "data" / "tuning" / "param_changes.jsonl"
            changed_items = [
                (k, old_state.get(k), new_state.get(k))
                for k in new_state
                if old_state.get(k) != new_state.get(k)
            ]
            if changed_items:
                changes_path.parent.mkdir(parents=True, exist_ok=True)
                now_iso = datetime.now(timezone.utc).isoformat()
                with changes_path.open("a", encoding="utf-8") as fh:
                    for param_name, old_val, new_val in changed_items:
                        fh.write(
                            json.dumps(
                                {
                                    "logged_at": now_iso,
                                    "symbol": symbol,
                                    "param": param_name,
                                    "old": old_val,
                                    "new": new_val,
                                    "api_synced": api_synced,
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
        except Exception:
            pass

    return {
        "symbol": symbol,
        "old": old_state,
        "new": new_state,
        "api_synced": api_synced,
        "api_message": api_message,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Cập nhật tham số SMC cho bot giao dịch RadarTrading.")
    parser.add_argument("--symbol", type=str, required=True, help="Symbol cần cập nhật (BTCUSDc hoặc XAUUSDc).")
    parser.add_argument("--trigger-tf", type=str, default=None, help="Trigger timeframe (ví dụ: 2min, 3min, 5min).")
    parser.add_argument("--setup-tf", type=str, default=None, help="Setup timeframe (ví dụ: 6min, 9min, 15min).")
    parser.add_argument("--macro-tf", type=str, default=None, help="Macro timeframe (ví dụ: 45min, 1h, 2h).")
    parser.add_argument("--displacement", type=float, default=None, help="Displacement ATR multiplier (ví dụ: 0.65, 0.75).")
    parser.add_argument("--sl-buffer", type=float, default=None, help="Buffer ATR multiplier cho Stop Loss (ví dụ: 0.8, 0.85).")
    parser.add_argument("--swing-left", type=int, default=None, help="Số nến swing bên trái (ví dụ: 2, 3).")
    parser.add_argument("--max-penetration", type=float, default=None, help="Max Penetration ATR multiplier cho Luồng 2 (ví dụ: 0.85, 1.0).")
    parser.add_argument("--min-wick-ratio", type=float, default=None, help="Min Wick/Body Ratio cho Luồng 2 (ví dụ: 1.1, 1.2).")
    parser.add_argument("--eqh-tolerance", type=float, default=None, help="EQH Tolerance ATR cho Luồng 2 (ví dụ: 0.10, 0.12).")
    parser.add_argument("--no-log-cooldown", action="store_true", help="Không ghi vào param_changes.jsonl (dùng khi chuyển đổi profile hệ thống).")
    args = parser.parse_args()

    result = update_params(
        symbol=args.symbol,
        trigger_tf=args.trigger_tf,
        setup_tf=args.setup_tf,
        macro_tf=args.macro_tf,
        displacement_mult=args.displacement,
        buffer_atr_mult=args.sl_buffer,
        swing_left=args.swing_left,
        max_penetration_atr=args.max_penetration,
        min_wick_body_ratio=args.min_wick_ratio,
        eqh_tolerance_atr=args.eqh_tolerance,
        log_cooldown=not args.no_log_cooldown,
    )

    sym = result["symbol"]
    old_s = result["old"]
    new_s = result["new"]

    print("=" * 60)
    print(f"[✓] ĐÃ CẬP NHẬT THAM SỐ SMC CHO {sym}:")
    print(f"  • Trigger TF        : {old_s['trigger_tf']} ➔ {new_s['trigger_tf']}")
    print(f"  • Setup TF          : {old_s['setup_tf']} ➔ {new_s['setup_tf']}")
    print(f"  • Macro TF          : {old_s['macro_tf']} ➔ {new_s['macro_tf']}")
    print(f"  • Displacement (L1) : {old_s['displacement_mult']}x ➔ {new_s['displacement_mult']}x")
    print(f"  • SL Buffer         : {old_s['buffer_atr_mult']}x ➔ {new_s['buffer_atr_mult']}x")
    print(f"  • Swing Left        : {old_s['swing_left']} ➔ {new_s['swing_left']}")
    print(f"  • Max Pen ATR (L2)  : {old_s.get('max_penetration_atr', 1.0)}x ➔ {new_s['max_penetration_atr']}x")
    print(f"  • Min Wick Ratio(L2): {old_s.get('min_wick_body_ratio', 1.2)}x ➔ {new_s['min_wick_body_ratio']}x")
    print(f"  • EQH Tol ATR (L2)  : {old_s.get('eqh_tolerance_atr', 0.12)}x ➔ {new_s['eqh_tolerance_atr']}x")
    print(f"  • SQLite DB         : Đã lưu thành công vào data/paper_trading.sqlite3")
    print(f"  • Live Engine       : {result.get('api_message', 'OK')}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())

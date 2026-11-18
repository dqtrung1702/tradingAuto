"""Script đánh giá Kết quả Giao dịch Thực tế (Trade Outcomes & R:R Simulation) cho chiến lược SMC.

Mô phỏng chi tiết kết quả từng lệnh sau khi đạt tín hiệu L4 (MSS + Displacement):
  - Giả lập khớp lệnh tại giá đóng cửa nến Trigger.
  - Đặt Stop Loss chuẩn theo bot: Vùng Zone (OB/FVG) ± (Buffer x ATR(14)).
  - Quét nến tương lai để xác định chạm Take Profit (nhiều mức R:R: 1.0R, 1.5R, 2.0R, 2.5R, 3.0R) hay Stop Loss.
  - Đo lường MAE (Max Adverse Excursion - độ sụt giảm sâu nhất) và MFE (Max Favorable Excursion - đỉnh lợi nhuận tối đa).
  - Thống kê: Win Rate (%), Expectancy (R/lệnh), Profit Factor, Max Drawdown (R), Thời gian giữ lệnh (Holding Time).

Tham số đầu vào:
  - symbol: Mã giao dịch (vd: btcusdc, xauusd, ethusdc, ...)
  - --trigger / -t: Khung nến Trigger (mặc định: 3min)
  - --setup / -s: Khung nến Setup (mặc định: 9min)
  - --macro / -m: Khung nến Macro (mặc định: 45min)
  - --disp / -d: Hệ số Displacement multiplier (mặc định: 0.4)
  - --hours / -H: Số giờ quét ngược về trước (mặc định: 48.0 giờ)
  - --atr-buffer: Hệ số nhân ATR làm buffer Stop Loss (mặc định: 0.8)
  - --rr-list: Danh sách các mức R:R cần đánh giá (mặc định: 1.0, 1.5, 2.0, 2.5, 3.0)
  - --max-hold: Số nến tối đa giữ lệnh trước khi timeout (mặc định: 120 nến)
  - --output / -o: Đường dẫn file markdown kết quả (.md)
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
import os
from pathlib import Path
import sys
from typing import Optional, List, Tuple, Dict, Any

import numpy as np
import pandas as pd

# Thêm root workspace vào sys.path
WORKSPACE_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(WORKSPACE_ROOT))

from app.indicators import atr
from app.smc_strategy import (
    find_order_blocks,
    find_fvgs,
    has_mss_displacement,
    determine_structure_bias,
    SMCZone,
)

TF_MINUTES: Dict[str, int] = {
    "1min": 1,
    "2min": 2,
    "3min": 3,
    "4min": 4,
    "5min": 5,
    "6min": 6,
    "9min": 9,
    "10min": 10,
    "12min": 12,
    "15min": 15,
    "20min": 20,
    "30min": 30,
    "45min": 45,
    "1h": 60,
    "2h": 120,
    "3h": 180,
    "4h": 240,
    "6h": 360,
    "8h": 480,
    "12h": 720,
    "1d": 1440,
}

TF_ALIASES: Dict[str, str] = {
    "1m": "1min",
    "2m": "2min",
    "3m": "3min",
    "4m": "4min",
    "5m": "5min",
    "6m": "6min",
    "9m": "9min",
    "10m": "10min",
    "12m": "12min",
    "15m": "15min",
    "20m": "20min",
    "30m": "30min",
    "45m": "45min",
    "1h": "1h",
    "4h": "4h",
}


@dataclass
class PendingSetup:
    zone: SMCZone
    stage: str  # "candidate" -> "retest"
    retest_at: Optional[pd.Timestamp] = None
    retest_bar_idx: Optional[int] = None


@dataclass
class SimulatedTrade:
    trade_id: int
    entry_time: pd.Timestamp
    entry_idx: int
    side: str  # "buy" or "sell"
    entry_price: float
    sl_price: float
    risk_points: float
    zone_kind: str
    zone_range: Tuple[float, float]
    atr_at_entry: float
    body_atr_ratio: float
    
    # Outcome tracking for multiple R:R targets
    # Dict mapping rr_target (e.g. 1.5) -> dict(result="win"|"loss"|"timeout", exit_time, exit_price, pnl_r, holding_bars)
    rr_outcomes: Dict[float, Dict[str, Any]] = field(default_factory=dict)
    
    # Excursion metrics (in R)
    mae_r: float = 0.0  # Max adverse excursion (độ sụt giảm tối đa)
    mfe_r: float = 0.0  # Max favorable excursion (lợi nhuận đỉnh tối đa)
    max_holding_bars: int = 0


def resolve_symbol_path(base_dir: Path, requested_symbol: str) -> str:
    """Tìm đúng tên thư mục symbol trong data/ohlcv không phân biệt hoa thường."""
    req_clean = requested_symbol.strip().upper()
    check_tf_dir = base_dir / "1min"
    if not check_tf_dir.exists():
        check_tf_dir = base_dir / "3min"
    if not check_tf_dir.exists():
        check_tf_dir = base_dir / "5min"
    if not check_tf_dir.exists():
        return req_clean

    available = [p.name for p in check_tf_dir.iterdir() if p.is_dir() or p.name.endswith(".parquet")]
    available_clean = [p.replace(".parquet", "") for p in available]

    for s in available_clean:
        if s.upper() == req_clean:
            return s

    matches = [s for s in available_clean if s.upper().startswith(req_clean)]
    if matches:
        for m in matches:
            if m.upper().endswith("C"):
                return m
        return matches[0]

    return req_clean


def load_tf_frame(
    ohlcv_base: Path,
    symbol: str,
    tf: str,
    cutoff_hours: float = 72.0,
) -> Optional[pd.DataFrame]:
    """Tải dữ liệu nến của một khung thời gian."""
    std_tf = TF_ALIASES.get(tf.lower(), tf)
    candidates = [
        ohlcv_base / std_tf / symbol,
        ohlcv_base / std_tf / f"{symbol}.parquet",
        ohlcv_base / std_tf / symbol.upper(),
        ohlcv_base / std_tf / f"{symbol.upper()}.parquet",
    ]
    for alias, s in TF_ALIASES.items():
        if s == std_tf:
            candidates.extend([
                ohlcv_base / alias / symbol,
                ohlcv_base / alias / f"{symbol}.parquet",
            ])

    found_path: Optional[Path] = None
    for cand in candidates:
        if cand.exists():
            found_path = cand
            break

    if found_path is None:
        return None

    try:
        df = pd.read_parquet(found_path)
        if df.empty or "datetime" not in df.columns:
            return None
        df["datetime"] = pd.to_datetime(df["datetime"])
        if df["datetime"].dt.tz is not None:
            df["datetime"] = df["datetime"].dt.tz_convert(None)
        df = df.sort_values("datetime").reset_index(drop=True)

        max_dt = df["datetime"].max()
        if max_dt is not None:
            min_dt = max_dt - pd.Timedelta(hours=cutoff_hours)
            df = df[df["datetime"] >= min_dt].reset_index(drop=True)

        delta = pd.Timedelta(minutes=TF_MINUTES.get(std_tf, 1))
        df["close_time"] = df["datetime"] + delta
        return df
    except Exception as e:
        print(f"Lỗi khi đọc file {found_path}: {e}")
        return None


def simulate_trade_exits(
    df_trigger: pd.DataFrame,
    entry_idx: int,
    side: str,
    entry_price: float,
    sl_price: float,
    risk_points: float,
    rr_list: List[float],
    max_hold_bars: int = 120,
) -> Tuple[Dict[float, Dict[str, Any]], float, float]:
    """Duyệt nến tương lai để xác định điểm chạm TP (theo từng RR) hoặc SL, đồng thời tính MAE/MFE."""
    outcomes: Dict[float, Dict[str, Any]] = {}
    total_bars = len(df_trigger)
    end_idx = min(total_bars, entry_idx + 1 + max_hold_bars)
    
    # Khởi tạo trạng thái cho mỗi RR
    active_rrs = set(rr_list)
    tp_targets: Dict[float, float] = {}
    for r in rr_list:
        if side == "buy":
            tp_targets[r] = entry_price + (risk_points * r)
        else:
            tp_targets[r] = entry_price - (risk_points * r)
            
    deepest_adverse_points = 0.0
    highest_favorable_points = 0.0

    for idx in range(entry_idx + 1, end_idx):
        bar = df_trigger.iloc[idx]
        b_high = float(bar["high"])
        b_low = float(bar["low"])
        b_close = float(bar["close"])
        b_open = float(bar["open"])
        b_time = pd.Timestamp(bar["datetime"])
        bars_held = idx - entry_idx

        # Cập nhật MAE và MFE
        if side == "buy":
            adverse = max(0.0, entry_price - b_low)
            favorable = max(0.0, b_high - entry_price)
        else:  # sell
            adverse = max(0.0, b_high - entry_price)
            favorable = max(0.0, entry_price - b_low)

        deepest_adverse_points = max(deepest_adverse_points, adverse)
        highest_favorable_points = max(highest_favorable_points, favorable)

        # Kiểm tra chạm SL
        sl_hit = (b_low <= sl_price) if side == "buy" else (b_high >= sl_price)

        # Kiểm tra từng RR
        resolved_this_bar: List[float] = []
        for r in list(active_rrs):
            tp_target = tp_targets[r]
            tp_hit = (b_high >= tp_target) if side == "buy" else (b_low <= tp_target)

            if tp_hit and sl_hit:
                # Nếu cả 2 đều chạm trong 1 cây nến: giả lập thận trọng (worst-case) dính SL trước
                outcomes[r] = {
                    "result": "loss",
                    "exit_time": b_time,
                    "exit_price": sl_price,
                    "pnl_r": -1.0,
                    "holding_bars": bars_held,
                }
                resolved_this_bar.append(r)
            elif sl_hit:
                outcomes[r] = {
                    "result": "loss",
                    "exit_time": b_time,
                    "exit_price": sl_price,
                    "pnl_r": -1.0,
                    "holding_bars": bars_held,
                }
                resolved_this_bar.append(r)
            elif tp_hit:
                outcomes[r] = {
                    "result": "win",
                    "exit_time": b_time,
                    "exit_price": tp_target,
                    "pnl_r": r,
                    "holding_bars": bars_held,
                }
                resolved_this_bar.append(r)

        for r in resolved_this_bar:
            active_rrs.remove(r)

        if not active_rrs:
            break

    # Nếu hết nến quét mà vẫn còn lệnh mở -> timeout
    if active_rrs:
        last_bar = df_trigger.iloc[min(total_bars - 1, end_idx - 1)]
        last_close = float(last_bar["close"])
        last_time = pd.Timestamp(last_bar["datetime"])
        bars_held = min(total_bars - 1, end_idx - 1) - entry_idx

        for r in active_rrs:
            if side == "buy":
                pnl_r = (last_close - entry_price) / max(risk_points, 1e-4)
            else:
                pnl_r = (entry_price - last_close) / max(risk_points, 1e-4)
            pnl_r = max(-1.0, min(r, pnl_r))

            outcomes[r] = {
                "result": "timeout",
                "exit_time": last_time,
                "exit_price": last_close,
                "pnl_r": round(pnl_r, 2),
                "holding_bars": bars_held,
            }

    mae_r = round(deepest_adverse_points / max(risk_points, 1e-4), 2)
    mfe_r = round(highest_favorable_points / max(risk_points, 1e-4), 2)
    return outcomes, mae_r, mfe_r


def run_trade_outcomes_simulation(
    df_trigger: pd.DataFrame,
    df_setup: pd.DataFrame,
    df_macro: pd.DataFrame,
    trigger_tf: str,
    setup_tf: str,
    macro_tf: str,
    eval_start: pd.Timestamp,
    eval_end: pd.Timestamp,
    displacement_mult: float = 0.4,
    atr_buffer: float = 0.8,
    rr_list: Optional[List[float]] = None,
    max_hold_bars: int = 120,
) -> Tuple[List[SimulatedTrade], Dict[str, Any]]:
    """Mô phỏng toàn bộ chu trình SMC và theo dõi kết quả từng lệnh."""
    if rr_list is None:
        rr_list = [1.0, 1.5, 2.0, 2.5, 3.0]

    sim_start = eval_start - pd.Timedelta(hours=6.0)
    trig_indices = df_trigger[df_trigger["datetime"] >= sim_start].index
    if len(trig_indices) == 0:
        return [], {}

    atr_series = atr(df_trigger, period=14)
    setup_close_times = pd.to_datetime(df_setup["close_time"]).values.astype("int64")
    macro_close_times = pd.to_datetime(df_macro["close_time"]).values.astype("int64")

    setup_state: Optional[PendingSetup] = None
    trades: List[SimulatedTrade] = []
    trade_counter = 0

    last_setup_len = -1
    last_macro_len = -1
    cached_macro_bias: Optional[str] = None
    cached_setup_bias: Optional[str] = None
    cached_eligible_zones: List[SMCZone] = []

    # Lưu thời điểm bận (đang có lệnh mở) để giả lập chế độ 1 position tại 1 thời điểm
    active_in_trade_until_idx = -1

    for idx in trig_indices:
        trig_bar = df_trigger.iloc[idx]
        trig_time = pd.Timestamp(trig_bar["datetime"])
        trig_close_time = pd.Timestamp(trig_bar["close_time"])
        trig_close_ns = trig_close_time.value

        # 1. Cập nhật Macro bias
        n_closed_macro = int(np.searchsorted(macro_close_times, trig_close_ns, side="right"))
        if n_closed_macro >= 10 and n_closed_macro != last_macro_len:
            last_macro_len = n_closed_macro
            sub_macro = df_macro.iloc[:n_closed_macro]
            cached_macro_bias = determine_structure_bias(sub_macro)

        # 2. Cập nhật Setup bias & Zones
        n_closed_setup = int(np.searchsorted(setup_close_times, trig_close_ns, side="right"))
        if n_closed_setup >= 10 and n_closed_setup != last_setup_len:
            last_setup_len = n_closed_setup
            sub_setup = df_setup.iloc[:n_closed_setup]
            cached_setup_bias = determine_structure_bias(sub_setup)

            if cached_macro_bias and cached_setup_bias == cached_macro_bias:
                obs = find_order_blocks(sub_setup, cached_macro_bias)
                fvgs = find_fvgs(sub_setup, cached_macro_bias)
                all_zones = obs + fvgs
                last_setup = sub_setup.iloc[-1]
                cached_eligible_zones = [
                    z for z in all_zones
                    if z.side == cached_macro_bias
                    and not (
                        (z.side == "buy" and float(last_setup["close"]) < z.lower)
                        or (z.side == "sell" and float(last_setup["close"]) > z.upper)
                    )
                ]
            else:
                cached_eligible_zones = []

        # Hủy setup nếu giá vi phạm vùng
        if setup_state is not None:
            zone = setup_state.zone
            invalidated = (
                (zone.side == "buy" and float(trig_bar["close"]) < zone.lower)
                or (zone.side == "sell" and float(trig_bar["close"]) > zone.upper)
            )
            if invalidated or (cached_setup_bias is not None and zone.side != cached_setup_bias):
                setup_state = None

        # Cập nhật zone mới nhất
        if cached_eligible_zones:
            latest_z = max(cached_eligible_zones, key=lambda z: pd.Timestamp(z.formed_at))
            if setup_state is None or pd.Timestamp(latest_z.formed_at) > pd.Timestamp(setup_state.zone.formed_at):
                setup_state = PendingSetup(zone=latest_z, stage="candidate")

        # 3. L3: Retest check
        if setup_state is not None and setup_state.stage == "candidate":
            zone = setup_state.zone
            if trig_time > pd.Timestamp(zone.formed_at):
                intersects = (float(trig_bar["low"]) <= zone.upper and float(trig_bar["high"]) >= zone.lower)
                if intersects:
                    setup_state.stage = "retest"
                    setup_state.retest_at = trig_time
                    setup_state.retest_bar_idx = idx

        # 4. L4: MSS & Displacement check
        if (
            setup_state is not None
            and setup_state.stage == "retest"
            and setup_state.retest_at is not None
        ):
            if trig_close_time > setup_state.retest_at:
                sub_trig = df_trigger.iloc[max(0, idx - 40) : idx + 1]
                if has_mss_displacement(sub_trig, setup_state.zone.side, displacement_atr=displacement_mult):
                    # Kiểm tra nến thuộc khoảng thời gian đánh giá
                    if eval_start <= trig_time <= eval_end:
                        current_atr = float(atr_series.iloc[idx]) if not pd.isna(atr_series.iloc[idx]) else 0.0
                        c_price = float(trig_bar["close"])
                        o_price = float(trig_bar["open"])
                        body = abs(c_price - o_price)
                        ratio = round(body / current_atr, 2) if current_atr > 0 else 0.0
                        zone = setup_state.zone
                        side = zone.side

                        # Tính Stop Loss theo bot logic: zone edge ± (buffer x ATR)
                        if side == "buy":
                            raw_sl = zone.lower - (current_atr * atr_buffer)
                            # Kiểm tra SL không được nằm trên hoặc quá gần entry
                            if raw_sl >= c_price:
                                raw_sl = c_price - max(current_atr * 1.5, 1e-4)
                        else:  # sell
                            raw_sl = zone.upper + (current_atr * atr_buffer)
                            if raw_sl <= c_price:
                                raw_sl = c_price + max(current_atr * 1.5, 1e-4)

                        risk_pts = abs(c_price - raw_sl)
                        if risk_pts > 0:
                            trade_counter += 1
                            # Mô phỏng khớp lệnh tương lai
                            outcomes, mae_r, mfe_r = simulate_trade_exits(
                                df_trigger=df_trigger,
                                entry_idx=idx,
                                side=side,
                                entry_price=c_price,
                                sl_price=raw_sl,
                                risk_points=risk_pts,
                                rr_list=rr_list,
                                max_hold_bars=max_hold_bars,
                            )

                            sim_trade = SimulatedTrade(
                                trade_id=trade_counter,
                                entry_time=trig_time,
                                entry_idx=idx,
                                side=side,
                                entry_price=round(c_price, 2),
                                sl_price=round(raw_sl, 2),
                                risk_points=round(risk_pts, 2),
                                zone_kind=zone.kind,
                                zone_range=(round(zone.lower, 2), round(zone.upper, 2)),
                                atr_at_entry=round(current_atr, 2),
                                body_atr_ratio=ratio,
                                rr_outcomes=outcomes,
                                mae_r=mae_r,
                                mfe_r=mfe_r,
                                max_holding_bars=max(o["holding_bars"] for o in outcomes.values()) if outcomes else 0,
                            )
                            trades.append(sim_trade)

                    # Reset setup sau khi đã kích hoạt L4 để tìm setup mới
                    setup_state = None

    # Tổng hợp thống kê theo từng mức RR
    summary_by_rr: Dict[float, Dict[str, Any]] = {}
    total_trades = len(trades)

    for r in rr_list:
        if total_trades == 0:
            summary_by_rr[r] = {
                "rr": r,
                "total": 0,
                "wins": 0,
                "losses": 0,
                "timeouts": 0,
                "win_rate": 0.0,
                "expectancy_r": 0.0,
                "profit_factor": 0.0,
                "net_r": 0.0,
                "max_consecutive_losses": 0,
                "avg_holding_bars": 0.0,
            }
            continue

        wins = sum(1 for t in trades if t.rr_outcomes.get(r, {}).get("result") == "win")
        losses = sum(1 for t in trades if t.rr_outcomes.get(r, {}).get("result") == "loss")
        timeouts = sum(1 for t in trades if t.rr_outcomes.get(r, {}).get("result") == "timeout")
        
        # Chỉ tính win rate trên các lệnh đã hoàn thành (win / loss)
        decided = wins + losses
        win_rate = (wins / decided * 100.0) if decided > 0 else 0.0
        
        net_r = sum(t.rr_outcomes.get(r, {}).get("pnl_r", 0.0) for t in trades)
        gross_win_r = wins * r
        gross_loss_r = losses * 1.0
        profit_factor = (gross_win_r / gross_loss_r) if gross_loss_r > 0 else (99.0 if gross_win_r > 0 else 0.0)
        
        # Kỳ vọng toán học Expectancy (R / lệnh)
        loss_rate = (losses / decided) if decided > 0 else 0.0
        wr_frac = win_rate / 100.0
        expectancy_r = (wr_frac * r) - (loss_rate * 1.0)

        # Chuỗi thua liên tiếp tối đa
        max_streak = 0
        curr_streak = 0
        for t in trades:
            res = t.rr_outcomes.get(r, {}).get("result")
            if res == "loss":
                curr_streak += 1
                max_streak = max(max_streak, curr_streak)
            elif res == "win":
                curr_streak = 0

        avg_bars = np.mean([t.rr_outcomes.get(r, {}).get("holding_bars", 0) for t in trades]) if trades else 0.0

        summary_by_rr[r] = {
            "rr": r,
            "total": total_trades,
            "wins": wins,
            "losses": losses,
            "timeouts": timeouts,
            "win_rate": round(win_rate, 1),
            "expectancy_r": round(expectancy_r, 2),
            "profit_factor": round(profit_factor, 2),
            "net_r": round(net_r, 2),
            "max_consecutive_losses": max_streak,
            "avg_holding_bars": round(float(avg_bars), 1),
        }

    meta = {
        "symbol": df_trigger.attrs.get("symbol", "N/A"),
        "trigger_tf": trigger_tf,
        "setup_tf": setup_tf,
        "macro_tf": macro_tf,
        "eval_start": eval_start,
        "eval_end": eval_end,
        "hours": round((eval_end - eval_start).total_seconds() / 3600.0, 1),
        "displacement_mult": displacement_mult,
        "atr_buffer": atr_buffer,
        "total_trades": total_trades,
        "avg_mae_r": round(float(np.mean([t.mae_r for t in trades])), 2) if trades else 0.0,
        "avg_mfe_r": round(float(np.mean([t.mfe_r for t in trades])), 2) if trades else 0.0,
    }

    return trades, {"summary_by_rr": summary_by_rr, "meta": meta}


def generate_markdown_report(
    trades: List[SimulatedTrade],
    sim_data: Dict[str, Any],
    rr_list: List[float],
) -> str:
    """Tạo báo cáo Markdown kết quả giả lập lệnh và tối ưu R:R chuyên sâu."""
    summary_by_rr = sim_data["summary_by_rr"]
    meta = sim_data["meta"]
    symbol = meta["symbol"]
    trig_tf = meta["trigger_tf"]
    setup_tf = meta["setup_tf"]
    macro_tf = meta["macro_tf"]
    disp_mult = meta["displacement_mult"]
    total_trades = meta["total_trades"]

    # Tìm mức RR có Expectancy cao nhất và Win Rate cao nhất
    best_exp_rr: Optional[Dict[str, Any]] = None
    best_wr_rr: Optional[Dict[str, Any]] = None

    if total_trades > 0:
        valid_summaries = [s for s in summary_by_rr.values() if s["wins"] + s["losses"] > 0]
        if valid_summaries:
            best_exp_rr = max(valid_summaries, key=lambda s: s["expectancy_r"])
            best_wr_rr = max(valid_summaries, key=lambda s: s["win_rate"])

    md: List[str] = []
    md.append(f"# BÁO CÁO ĐÁNH GIÁ KẾT QUẢ GIAO DỊCH THỰC TẾ & TỐI ƯU R:R")
    md.append(f"")
    md.append(f"> **Mã giao dịch**: `{symbol}` | **Khoảng thời gian**: `{meta['hours']:.1f} giờ` gần nhất")
    md.append(f"> **Thời gian quét**: từ `{meta['eval_start'].strftime('%Y-%m-%d %H:%M')}` đến `{meta['eval_end'].strftime('%Y-%m-%d %H:%M')}`")
    md.append(f"> **Bộ khung SMC**: Trigger = **`{trig_tf}`**, Setup = **`{setup_tf}`**, Macro = **`{macro_tf}`**")
    md.append(f"> **Hệ số Displacement**: `{disp_mult:.2f}x ATR` | **Buffer Stop Loss**: `{meta['atr_buffer']}x ATR`")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 1. Tóm tắt điều hành & Khuyến nghị
    md.append(f"## 1. Tóm Tắt Kết Quả & Khuyến Nghị Tối Ưu")
    md.append(f"")
    if total_trades > 0 and best_exp_rr:
        exp_sign = "+" if best_exp_rr['expectancy_r'] > 0 else ""
        net_sign = "+" if best_exp_rr['net_r'] > 0 else ""
        md.append(f"> [!TIP]")
        md.append(f"> ### Khuyến nghị mức R:R tối ưu: **`1:{best_exp_rr['rr']:.1f}`**")
        md.append(f"> - **Kỳ vọng lợi nhuận (Expectancy)**: **`{exp_sign}{best_exp_rr['expectancy_r']:.2f}R`** trên mỗi lệnh giao dịch")
        md.append(f"> - **Tỷ lệ thắng (Win Rate)**: **`{best_exp_rr['win_rate']:.1f}%`** ({best_exp_rr['wins']} Thắng / {best_exp_rr['losses']} Thua)")
        md.append(f"> - **Profit Factor**: **`{best_exp_rr['profit_factor']:.2f}`** | **Lợi nhuận ròng**: **`{net_sign}{best_exp_rr['net_r']:.1f}R`**")
        md.append(f"> - **Chuỗi thua tối đa**: `{best_exp_rr['max_consecutive_losses']} lệnh` | **Thời gian giữ lệnh TB**: `{best_exp_rr['avg_holding_bars']:.0f} nến` (~{best_exp_rr['avg_holding_bars'] * TF_MINUTES.get(trig_tf, 3):.0f} phút)")
        md.append(f"> - **Biên độ lợi nhuận đỉnh TB (MFE)**: `{meta['avg_mfe_r']:.2f}R` | **Độ sụt giảm tối đa TB (MAE)**: `{meta['avg_mae_r']:.2f}R`")
    else:
        md.append(f"> [!NOTE]")
        md.append(f"> Không ghi nhận lệnh L4 nào đủ điều kiện vào lệnh trong khoảng thời gian khảo sát.")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 2. Bảng so sánh các mức R:R
    md.append(f"## 2. Bảng So Sánh Hiệu Suất Theo Các Mục Tiêu R:R (1.0R $\\rightarrow$ 3.0R)")
    md.append(f"")
    md.append(f"| Mục Tiêu R:R | Số Lệnh | Thắng (Win) | Thua (Loss) | Win Rate (%) | Kỳ Vọng (R/lệnh) | Profit Factor | Lợi Nhuận Ròng | Chuỗi Thua Max | Thời Gian Giữ (Nến) | Đánh Giá |")
    md.append(f"| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")

    for r in rr_list:
        s = summary_by_rr[r]
        rr_val = s["rr"]
        is_best_exp = (best_exp_rr is not None and rr_val == best_exp_rr["rr"])
        is_best_wr = (best_wr_rr is not None and rr_val == best_wr_rr["rr"] and not is_best_exp)

        if is_best_exp:
            badge = "🥇 **Kỳ Vọng Cao Nhất**"
        elif is_best_wr:
            badge = "🛡️ **Win Rate Cao Nhất**"
        elif s["expectancy_r"] > 0:
            badge = "✅ Lợi Nhuận Dương"
        else:
            badge = "⚠️ Lợi Nhuận Âm"

        exp_str = f"**{s['expectancy_r']:+.2f}R**" if is_best_exp else f"{s['expectancy_r']:+.2f}R"
        wr_str = f"**{s['win_rate']:.1f}%**" if is_best_wr or is_best_exp else f"{s['win_rate']:.1f}%"
        net_str = f"**{s['net_r']:+.1f}R**" if is_best_exp else f"{s['net_r']:+.1f}R"

        md.append(
            f"| **1:{rr_val:.1f}** | {s['total']} | {s['wins']} | {s['losses']} | {wr_str} | "
            f"{exp_str} | {s['profit_factor']:.2f} | {net_str} | {s['max_consecutive_losses']} | "
            f"{s['avg_holding_bars']:.1f} | {badge} |"
        )

    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 3. Nhật ký chi tiết từng lệnh (Trade Log)
    md.append(f"## 3. Nhật Ký Chi Tiết Từng Lệnh Giao Dịch (Trade Journal)")
    md.append(f"")
    if total_trades > 0:
        md.append(f"| # | Thời Gian Vào | Chiều | Giá Vào (Entry) | Giá Cắt Lỗ (SL) | Rủi Ro (Pts) | Đỉnh Lời (MFE) | Sụt Giảm (MAE) | Kq 1:1.0 | Kq 1:1.5 | Kq 1:2.0 | Kq 1:3.0 |")
        md.append(f"| :-: | :---: | :-: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")

        for t in trades:
            side_badge = "🟢 BUY" if t.side == "buy" else "🔴 SELL"
            
            def fmt_res(r_target: float) -> str:
                o = t.rr_outcomes.get(r_target, {})
                res = o.get("result", "-")
                if res == "win":
                    return "✅ TP"
                elif res == "loss":
                    return "❌ SL"
                elif res == "timeout":
                    return f"⏱️ {o.get('pnl_r', 0):+.1f}R"
                return "-"

            md.append(
                f"| {t.trade_id} | `{t.entry_time.strftime('%m-%d %H:%M')}` | {side_badge} | "
                f"`{t.entry_price:,.2f}` | `{t.sl_price:,.2f}` | `{t.risk_points:,.1f}` | "
                f"`+{t.mfe_r:.1f}R` | `-{t.mae_r:.1f}R` | "
                f"{fmt_res(1.0)} | {fmt_res(1.5)} | {fmt_res(2.0)} | {fmt_res(3.0)} |"
            )
    else:
        md.append(f"*Không có lệnh nào.*")

    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 4. Phân tích MAE/MFE & Lời khuyên vận hành
    md.append(f"## 4. Phân Tích Chuyên Sâu MAE / MFE & Khuyến Nghị Vận Hành")
    md.append(f"")
    md.append(f"1. **Phân tích độ sụt giảm tối đa (MAE - Maximum Adverse Excursion)**:")
    md.append(f"   - **MAE trung bình = `{meta['avg_mae_r']:.2f}R`**.")
    if meta['avg_mae_r'] < 0.5:
        md.append(f"   - Giá hiếm khi lùi sâu về phía Stop Loss trước khi đảo chiều. Khoảng cách Stop Loss đặt theo vùng Zone kèm buffer `{meta['atr_buffer']}x ATR` hiện tại là **rất an toàn và tối ưu**.")
    else:
        md.append(f"   - Lệnh có xu hướng bị lùi sâu về gần Stop Loss. Cần lưu ý không thu hẹp Stop Loss quá mức để tránh bị quét râu nến (whipsaw).")
    md.append(f"")
    md.append(f"2. **Phân tích tiềm năng lợi nhuận tối đa (MFE - Maximum Favorable Excursion)**:")
    md.append(f"   - **MFE trung bình = `{meta['avg_mfe_r']:.2f}R`**.")
    if best_exp_rr:
        md.append(f"   - Thị trường thường cho phép giá chạy tối đa tới `{meta['avg_mfe_r']:.1f}R`. Việc chốt lời tại mức **`1:{best_exp_rr['rr']:.1f}`** giúp hiện thực hóa tối đa lợi nhuận trước khi giá quay đầu đảo chiều.")
    md.append(f"")
    md.append(f"3. **Quy tắc quản lý vốn khuyến nghị cho Bot**:")
    if best_exp_rr:
        md.append(f"   - Với chuỗi thua tối đa là `{best_exp_rr['max_consecutive_losses']} lệnh`, để tài khoản $500 an toàn với Daily Loss 2% ($10), mỗi lệnh nên rủi ro tối đa `0.5% - 1.0%` vốn ($2.5 - $5.0 USD).")
    md.append(f"")
    return "\n".join(md)


def main():
    parser = argparse.ArgumentParser(
        description="Đánh giá kết quả giao dịch thực tế (Trade Outcomes & R:R Simulation) cho SMC Bot."
    )
    parser.add_argument("symbol", type=str, help="Mã giao dịch (vd: btcusdc, xauusd, XAUUSDC, ...)")
    parser.add_argument(
        "--trigger", "-t", type=str, default="3min", help="Khung nến Trigger (mặc định: 3min)"
    )
    parser.add_argument(
        "--setup", "-s", type=str, default="9min", help="Khung nến Setup (mặc định: 9min)"
    )
    parser.add_argument(
        "--macro", "-m", type=str, default="45min", help="Khung nến Macro (mặc định: 45min)"
    )
    parser.add_argument(
        "--disp", "-d", type=float, default=0.4, help="Hệ số Displacement multiplier (mặc định: 0.4)"
    )
    parser.add_argument(
        "--hours", "-H", type=float, default=48.0, help="Số giờ quét ngược về trước (mặc định: 48.0)"
    )
    parser.add_argument(
        "--atr-buffer", type=float, default=0.8, help="Hệ số buffer ATR cho Stop Loss (mặc định: 0.8)"
    )
    parser.add_argument(
        "--rr", type=str, default="1.0,1.5,2.0,2.5,3.0", help="Danh sách R:R phân cách bởi dấu phẩy (mặc định: 1.0,1.5,2.0,2.5,3.0)"
    )
    parser.add_argument(
        "--max-hold", type=int, default=120, help="Số nến tối đa giữ lệnh (mặc định: 120 nến)"
    )
    parser.add_argument(
        "--output", "-o", type=str, default=None, help="Đường dẫn file markdown xuất ra (.md)"
    )

    args = parser.parse_args()

    ohlcv_base = WORKSPACE_ROOT / "data" / "ohlcv"
    if not ohlcv_base.exists():
        print(f"Lỗi: Không tìm thấy thư mục dữ liệu OHLCV tại {ohlcv_base}")
        sys.exit(1)

    resolved_symbol = resolve_symbol_path(ohlcv_base, args.symbol)

    # Phân tích danh sách R:R
    try:
        rr_list = [float(x.strip()) for x in args.rr.split(",") if x.strip()]
        rr_list = sorted(list(set(rr_list)))
    except ValueError:
        rr_list = [1.0, 1.5, 2.0, 2.5, 3.0]

    print(f"============================================================")
    print(f"ĐÁNH GIÁ KẾT QUẢ GIAO DỊCH THỰC TẾ & TỐI ƯU R:R (SMC OUTCOMES)")
    print(f"Mã: '{resolved_symbol}' | Bộ TF: Trigger={args.trigger}, Setup={args.setup}, Macro={args.macro}")
    print(f"Displacement: {args.disp:.2f}x ATR | Buffer SL: {args.atr_buffer:.2f}x ATR | Quét: {args.hours:.1f} giờ")
    print(f"Dải R:R kiểm thử: {', '.join(f'1:{r}' for r in rr_list)}")
    print(f"============================================================")

    cutoff = max(args.hours + 48.0, 96.0)
    df_trigger = load_tf_frame(ohlcv_base, resolved_symbol, args.trigger, cutoff)
    df_setup = load_tf_frame(ohlcv_base, resolved_symbol, args.setup, cutoff)
    df_macro = load_tf_frame(ohlcv_base, resolved_symbol, args.macro, cutoff)

    if df_trigger is None or df_setup is None or df_macro is None:
        missing = []
        if df_trigger is None: missing.append(f"Trigger ({args.trigger})")
        if df_setup is None: missing.append(f"Setup ({args.setup})")
        if df_macro is None: missing.append(f"Macro ({args.macro})")
        print(f"Lỗi: Không tìm thấy dữ liệu cho khung: {', '.join(missing)}")
        sys.exit(1)

    df_trigger.attrs["symbol"] = resolved_symbol

    latest_dt = df_trigger["datetime"].max()
    eval_end = latest_dt
    eval_start = eval_end - pd.Timedelta(hours=args.hours)

    print(f"Đang chạy mô phỏng giao dịch...")
    trades, sim_data = run_trade_outcomes_simulation(
        df_trigger=df_trigger,
        df_setup=df_setup,
        df_macro=df_macro,
        trigger_tf=args.trigger,
        setup_tf=args.setup,
        macro_tf=args.macro,
        eval_start=eval_start,
        eval_end=eval_end,
        displacement_mult=args.disp,
        atr_buffer=args.atr_buffer,
        rr_list=rr_list,
        max_hold_bars=args.max_hold,
    )

    print(f"-> Ghi nhận: {len(trades)} lệnh L4 kích hoạt.")

    # Hiển thị kết quả ra màn hình console
    summary_by_rr = sim_data["summary_by_rr"]
    print(f"\n--- BẢNG HIỆU SUẤT THEO R:R ---")
    print(f"{'Mục Tiêu':<10} | {'Tổng':<6} | {'Thắng':<6} | {'Thua':<6} | {'Win Rate':<10} | {'Kỳ Vọng':<12} | {'PF':<6} | {'Net R':<8}")
    print("-" * 75)
    for r in rr_list:
        s = summary_by_rr[r]
        print(
            f"1:{s['rr']:<7.1f} | {s['total']:<6} | {s['wins']:<6} | {s['losses']:<6} | "
            f"{s['win_rate']:>6.1f}%   | {s['expectancy_r']:>+7.2f}R    | {s['profit_factor']:>5.2f} | {s['net_r']:>+7.1f}R"
        )

    # Xuất báo cáo Markdown
    reports_dir = WORKSPACE_ROOT / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    if args.output:
        out_path = Path(args.output)
        if not out_path.is_absolute():
            out_path = WORKSPACE_ROOT / out_path
    else:
        now_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = reports_dir / f"trade_outcomes_{resolved_symbol.lower()}_{now_str}.md"

    md_content = generate_markdown_report(trades, sim_data, rr_list)
    out_path.write_text(md_content, encoding="utf-8")
    print(f"\n✓ Đã xuất báo cáo chi tiết ra file: {out_path.resolve()}")


if __name__ == "__main__":
    main()

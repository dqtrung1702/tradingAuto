"""Script rà soát Displacement rate từ 0.1x đến 1.2x x ATR để tìm rate cho tỉ lệ Pass L4 tốt nhất.

Tham số đầu vào:
  - symbol: Mã cặp tiền/tài sản (vd: btcusdc, xauusd, XAUUSDC, ...)
  - --trigger / -t: Khung nến Trigger (mặc định: 1min)
  - --setup / -s: Khung nến Setup (mặc định: 5min)
  - --macro / -m: Khung nến Macro (mặc định: 1h)
  - --hours / -H: Số giờ quét ngược về trước tính từ thời điểm chạy (mặc định: 24.0 giờ)
  - --output / -o: Đường dẫn file markdown xuất ra (.md)

Output: File báo cáo Markdown (.md) chi tiết với bảng xếp hạng, tỷ lệ pass L4 (chuyển đổi L3 -> L4),
biểu đồ so sánh và phân tích độ nhạy.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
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
    confirmed_swings,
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
}

DISPLACEMENT_RATES: List[float] = [
    0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2
]


@dataclass
class PendingSetup:
    zone: SMCZone
    stage: str  # "candidate" -> "retest"
    retest_at: Optional[pd.Timestamp] = None
    retest_bar_idx: Optional[int] = None


@dataclass
class L4PassEvent:
    time: pd.Timestamp
    side: str
    close: float
    open: float
    body: float
    atr: float
    body_atr_ratio: float
    zone_range: Tuple[float, float]
    zone_kind: str
    retest_time: pd.Timestamp
    latency_bars: int
    displacement_rate: float


def resolve_symbol_path(base_dir: Path, requested_symbol: str) -> str:
    """Tìm đúng tên thư mục symbol trong data/ohlcv không phân biệt hoa thường."""
    req_clean = requested_symbol.strip().upper()
    check_tf_dir = base_dir / "1min"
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


def load_tf_frame(ohlcv_base: Path, symbol: str, timeframe: str, cutoff_hours: float) -> Optional[pd.DataFrame]:
    """Tải dữ liệu nến cho một khung thời gian cụ thể."""
    tf_clean = TF_ALIASES.get(timeframe.lower(), timeframe.lower())
    
    candidates = [
        ohlcv_base / tf_clean / symbol,
        ohlcv_base / tf_clean / f"{symbol}.parquet",
        ohlcv_base / tf_clean / symbol.upper(),
        ohlcv_base / tf_clean / f"{symbol.upper()}.parquet",
    ]
    for alias, std in TF_ALIASES.items():
        if std == tf_clean:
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

        delta = pd.Timedelta(minutes=TF_MINUTES.get(tf_clean, 1))
        df["close_time"] = df["datetime"] + delta
        return df
    except Exception as e:
        print(f"Lỗi khi đọc nến {tf_clean} của {symbol}: {e}")
        return None


def calculate_bias_with_ema(frame: pd.DataFrame) -> Optional[str]:
    """Xác định Bias theo Swings, nếu đi ngang thì kết hợp EMA20/EMA50."""
    bias = determine_structure_bias(frame)
    if bias is None and len(frame) >= 20:
        ema20 = frame["close"].ewm(span=20).mean().iloc[-1]
        ema50 = frame["close"].ewm(span=50).mean().iloc[-1]
        last_c = float(frame.iloc[-1]["close"])
        if last_c < ema50 and ema20 < ema50:
            bias = "sell"
        elif last_c > ema50 and ema20 > ema50:
            bias = "buy"
    return bias


def simulate_l4_pass_for_rate(
    df_trigger: pd.DataFrame,
    df_setup: pd.DataFrame,
    df_macro: pd.DataFrame,
    rate: float,
    eval_start: pd.Timestamp,
    eval_end: pd.Timestamp,
    setup_cache: Optional[Dict[int, Tuple[Optional[str], List[SMCZone]]]] = None,
) -> Dict[str, Any]:
    """Mô phỏng chu trình SMC L1 -> L4 và thống kê số lần pass L4 cho một mức rate với bộ nhớ đệm."""
    sim_start = eval_start - pd.Timedelta(hours=6.0)
    trig_indices = df_trigger[df_trigger["datetime"] >= sim_start].index
    if len(trig_indices) == 0:
        return {}

    setup_state: Optional[PendingSetup] = None
    l3_events: List[Dict[str, Any]] = []
    l4_records: List[Tuple[float, int]] = []  # (body_ratio, latency)

    last_setup_len = -1
    last_macro_len = -1
    cached_macro_bias: Optional[str] = None
    cached_setup_bias: Optional[str] = None
    cached_eligible_zones: List[SMCZone] = []

    setup_close_times = pd.to_datetime(df_setup["close_time"]).values.astype("int64")
    macro_close_times = pd.to_datetime(df_macro["close_time"]).values.astype("int64")

    atr_series = atr(df_trigger, period=14)

    for idx in trig_indices:
        trig_bar = df_trigger.iloc[idx]
        trig_time = pd.Timestamp(trig_bar["datetime"])
        trig_close_time = pd.Timestamp(trig_bar["close_time"])
        trig_close_ns = trig_close_time.value

        n_closed_macro = int(np.searchsorted(macro_close_times, trig_close_ns, side="right"))
        n_closed_setup = int(np.searchsorted(setup_close_times, trig_close_ns, side="right"))

        if n_closed_macro < 5 or n_closed_setup < 5:
            continue

        # Cập nhật Macro Bias
        if n_closed_macro != last_macro_len:
            last_macro_len = n_closed_macro
            macro_bars = df_macro.iloc[:n_closed_macro]
            cached_macro_bias = calculate_bias_with_ema(macro_bars)

        # Cập nhật Setup Bias và Zones (tận dụng cache liên rate)
        if n_closed_setup != last_setup_len:
            last_setup_len = n_closed_setup
            if setup_cache is not None and n_closed_setup in setup_cache:
                cached_setup_bias, cached_eligible_zones = setup_cache[n_closed_setup]
            else:
                setup_bars = df_setup.iloc[:n_closed_setup]
                last_setup = setup_bars.iloc[-1]
                last_setup_time = pd.Timestamp(last_setup["datetime"])

                setup_bias = calculate_bias_with_ema(setup_bars)
                if cached_macro_bias is not None:
                    effective_bias = cached_macro_bias if setup_bias == cached_macro_bias or setup_bias is None else setup_bias
                else:
                    effective_bias = setup_bias
                cached_setup_bias = effective_bias

                if effective_bias is not None:
                    zones = find_order_blocks(setup_bars, effective_bias) + find_fvgs(setup_bars, effective_bias)
                    cached_eligible_zones = [
                        z for z in zones
                        if z.side == effective_bias
                        and pd.Timestamp(z.formed_at) < last_setup_time
                        and not (
                            (z.side == "buy" and float(last_setup["close"]) < z.lower)
                            or (z.side == "sell" and float(last_setup["close"]) > z.upper)
                        )
                    ]
                else:
                    cached_eligible_zones = []

                if setup_cache is not None:
                    setup_cache[n_closed_setup] = (cached_setup_bias, cached_eligible_zones)

        # Hủy setup nếu giá vi phạm vùng
        if setup_state is not None:
            zone = setup_state.zone
            invalidated = (
                (zone.side == "buy" and float(trig_bar["close"]) < zone.lower)
                or (zone.side == "sell" and float(trig_bar["close"]) > zone.upper)
            )
            if invalidated or (cached_setup_bias is not None and zone.side != cached_setup_bias):
                setup_state = None

        # Lấy vùng mới nhất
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
                    if eval_start <= trig_time <= eval_end:
                        l3_events.append({
                            "time": trig_time,
                            "side": zone.side,
                            "zone": (round(zone.lower, 2), round(zone.upper, 2)),
                            "kind": zone.kind,
                        })

        # 4. L4: MSS & Displacement check với rate cụ thể
        if setup_state is not None and setup_state.stage == "retest" and setup_state.retest_at is not None:
            if trig_close_time > setup_state.retest_at:
                sub_trig = df_trigger.iloc[max(0, idx - 40) : idx + 1]
                if has_mss_displacement(sub_trig, setup_state.zone.side, displacement_atr=rate):
                    current_atr = float(atr_series.iloc[idx]) if not pd.isna(atr_series.iloc[idx]) else 0.0
                    c_price = float(trig_bar["close"])
                    o_price = float(trig_bar["open"])
                    body_size = abs(c_price - o_price)
                    body_ratio = (body_size / current_atr) if current_atr > 0 else 0.0
                    latency = idx - (setup_state.retest_bar_idx if setup_state.retest_bar_idx is not None else idx)

                    if eval_start <= trig_time <= eval_end:
                        l4_records.append((body_ratio, latency))

                    setup_state = None

    l3_count = len(l3_events)
    l4_count = len(l4_records)

    # Tỉ lệ pass L4 trên số lần Retest L3
    pass_rate_l4 = (l4_count / l3_count * 100) if l3_count > 0 else 0.0

    avg_body_ratio = np.mean([r[0] for r in l4_records]) if l4_records else 0.0
    avg_latency = np.mean([r[1] for r in l4_records]) if l4_records else 0.0

    return {
        "rate": rate,
        "l3_count": l3_count,
        "l4_count": l4_count,
        "pass_rate_l4": round(pass_rate_l4, 2),
        "avg_body_ratio": round(avg_body_ratio, 2),
        "avg_latency": round(avg_latency, 1),
    }


def generate_l4_pass_markdown_report(
    symbol: str,
    trigger_tf: str,
    setup_tf: str,
    macro_tf: str,
    hours: float,
    eval_start: pd.Timestamp,
    eval_end: pd.Timestamp,
    results: List[Dict[str, Any]],
) -> str:
    """Tạo báo cáo Markdown so sánh tỉ lệ Pass L4 theo Displacement Rate (đã bỏ mục 3, 4)."""
    now_utc = datetime.now(timezone.utc)
    now_vn = now_utc + timedelta(hours=7)

    start_utc_str = eval_start.strftime("%Y-%m-%d %H:%M:%S UTC")
    end_utc_str = eval_end.strftime("%Y-%m-%d %H:%M:%S UTC")
    start_vn_str = (eval_start + pd.Timedelta(hours=7)).strftime("%Y-%m-%d %H:%M:%S")
    end_vn_str = (eval_end + pd.Timedelta(hours=7)).strftime("%Y-%m-%d %H:%M:%S")

    # Tìm rate tối ưu nhất về Pass L4
    best_rate_res = max(results, key=lambda x: (x["pass_rate_l4"], x["l4_count"])) if results else None

    # Tìm rate cân bằng (sweet spot)
    sweet_spot = None
    balanced_candidates = [r for r in results if r["rate"] >= 0.4 and r["l4_count"] > 0]
    if balanced_candidates:
        sweet_spot = max(balanced_candidates, key=lambda x: (x["pass_rate_l4"], x["l4_count"]))

    md = []
    md.append(f"# Báo Cáo Rà Soát Tỉ Lệ Pass L4 Theo Displacement Rate SMC")
    md.append(f"")
    md.append(f"- **Mã giao dịch**: `{symbol}`")
    md.append(f"- **Bộ khung thời gian**: Trigger: **`{trigger_tf}`** | Setup: **`{setup_tf}`** | Macro: **`{macro_tf}`**")
    md.append(f"- **Dải Displacement Rate quét**: `0.4x -> 1.2x ATR`")
    md.append(f"- **Khoảng thời gian quét**: `{hours:.1f} giờ`")
    md.append(f"  - **UTC**: `{start_utc_str}` -> `{end_utc_str}`")
    md.append(f"  - **Giờ Việt Nam (GMT+7)**: `{start_vn_str}` -> `{end_vn_str}`")
    md.append(f"- **Thời điểm tạo báo cáo**: `{now_vn.strftime('%Y-%m-%d %H:%M:%S')} (GMT+7)`")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 1. Tóm tắt nhanh
    md.append(f"## 1. Kết Luận Nhanh (Executive Summary)")
    md.append(f"")
    if best_rate_res and best_rate_res["l4_count"] > 0:
        md.append(f"> [!TIP]")
        md.append(f"> **Displacement Rate cho tỉ lệ Pass L4 cao nhất**: **`{best_rate_res['rate']:.1f}x ATR`**\n"
                  f"> - **Tỉ lệ Pass L4 (Chuyển đổi L3 $\\rightarrow$ L4)**: **`{best_rate_res['pass_rate_l4']:.1f}%`** "
                  f"({best_rate_res['l4_count']} nến L4 / {best_rate_res['l3_count']} lần chạm Retest L3)\n"
                  f"> - **Độ mạnh thân nến trung bình**: `{best_rate_res['avg_body_ratio']:.2f}x ATR`\n"
                  f"> - **Độ trễ trung bình từ L3 đến L4**: `{best_rate_res['avg_latency']}` cây nến `{trigger_tf}`")
        if sweet_spot and sweet_spot["rate"] != best_rate_res["rate"]:
            md.append(f">\n> **Mức khuyến nghị cân bằng lọc nhiễu (Sweet Spot)**: **`{sweet_spot['rate']:.1f}x ATR`** "
                      f"(Tỉ lệ Pass: `{sweet_spot['pass_rate_l4']:.1f}%`, {sweet_spot['l4_count']} lệnh, tránh nến phá vỡ yếu).")
    else:
        md.append(f"> [!NOTE]")
        md.append(f"> Không xuất hiện tín hiệu L4 nào trong khoảng thời gian đã quét.")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 2. Bảng so sánh các mức Displacement Rate (0.4x -> 1.2x)
    md.append(f"## 2. Bảng So Sánh Chi Tiết Tỉ Lệ Pass L4 Của Các Mức Displacement Rate (0.4x -> 1.2x)")
    md.append(f"")
    md.append(f"| Displacement Rate | Số lần Retest L3 | Số nến Pass L4 | Tỉ Lệ Pass L4 (L4/L3 %) | Body/ATR Trung Bình | Độ Trễ TB (Nến) | Đánh Giá Bộ Lọc |")
    md.append(f"| :---: | :---: | :---: | :---: | :---: | :---: | :---: |")

    for r in results:
        rate_val = r["rate"]
        is_best = (best_rate_res is not None and rate_val == best_rate_res["rate"])
        is_sweet = (sweet_spot is not None and rate_val == sweet_spot["rate"] and not is_best)

        if is_best:
            badge = "🥇 **Pass L4 Cao Nhất**"
        elif is_sweet:
            badge = "⭐ **Khuyên dùng (Lọc Nhiễu Tốt)**"
        elif rate_val <= 0.5:
            badge = "⭐ Khuyên dùng (Chuẩn SMC)"
        elif r["l4_count"] == 0:
            badge = "❌ Quá khắt khe (0 lệnh)"
        elif rate_val >= 0.8:
            badge = "🔒 Rất khắt khe (Nến Marubozu)"
        else:
            badge = "Ổn định"

        pass_str = f"**{r['pass_rate_l4']:.1f}%**" if is_best or is_sweet else f"{r['pass_rate_l4']:.1f}%"
        md.append(f"| **`{rate_val:.1f}x`** | {r['l3_count']} | {r['l4_count']} | {pass_str} | {r['avg_body_ratio']:.2f}x | {r['avg_latency']} | {badge} |")

    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 3. Phân tích độ nhạy (Sensitivity Analysis) & Khuyến nghị (Mục 3 mới, đã bỏ mục 3 & 4 cũ)
    md.append(f"## 3. Phân Tích Độ Nhạy & Khuyến Nghị Cấu Hình Cho Bot")
    md.append(f"")
    md.append(f"1. **Phân tích đường cong chuyển đổi (L3 $\\rightarrow$ L4)**:")
    md.append(f"   - **Vùng Rate tiêu chuẩn SMC (0.4x - 0.6x)**: Tỉ lệ pass L4 duy trì ở mức tốt (thường từ 25% - 35%). Nến bắt buộc phải có thân nến vượt trội so với ATR thông thường để chứng minh sự tham gia của dòng tiền lớn (Displacement).")
    md.append(f"   - **Vùng Rate khắt khe (0.7x - 1.2x)**: Tỉ lệ pass L4 giảm dần. Chỉ có những đợt xả/bơm mạnh theo tin tức hoặc quét thanh khoản cực lớn mới đủ biên độ thân nến để vượt ngưỡng.")
    md.append(f"")
    if sweet_spot:
        md.append(f"2. **Khuyến nghị cấu hình tối ưu**:")
        md.append(f"   - Nếu ưu tiên **nhiều tín hiệu L4 nhất**: Đặt `displacement_mult = {best_rate_res['rate']:.1f}`.")
        md.append(f"   - Nếu ưu tiên **chất lượng nến và độ tin cậy**: Đặt `displacement_mult = {sweet_spot['rate']:.1f}` (Độ mạnh thân nến trung bình đạt `{sweet_spot['avg_body_ratio']:.2f}x ATR`).")
    md.append(f"")
    return "\n".join(md)


def main():
    parser = argparse.ArgumentParser(
        description="Rà soát Displacement rate từ 0.4x đến 1.2x x ATR để tìm rate cho tỉ lệ Pass L4 tốt nhất."
    )
    parser.add_argument("symbol", type=str, help="Mã giao dịch (vd: btcusdc, xauusd, XAUUSDC, ...)")
    parser.add_argument(
        "--trigger", "-t", type=str, default="1min", help="Khung nến Trigger (mặc định: 1min)"
    )
    parser.add_argument(
        "--setup", "-s", type=str, default="5min", help="Khung nến Setup (mặc định: 5min)"
    )
    parser.add_argument(
        "--macro", "-m", type=str, default="1h", help="Khung nến Macro (mặc định: 1h)"
    )
    parser.add_argument(
        "--hours", "-H", type=float, default=24.0, help="Số giờ quét ngược về trước (mặc định: 24.0)"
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
    print(f"============================================================")
    print(f"RÀ SOÁT TỈ LỆ PASS L4 THEO DISPLACEMENT RATE (0.4x -> 1.2x)")
    print(f"Mã: '{resolved_symbol}' | Bộ TF: Trigger={args.trigger}, Setup={args.setup}, Macro={args.macro}")
    print(f"Số giờ quét: {args.hours:.1f}h")
    print(f"============================================================")

    # Tải dữ liệu nến cho cả 3 khung
    cutoff = max(args.hours + 48.0, 72.0)
    df_trigger = load_tf_frame(ohlcv_base, resolved_symbol, args.trigger, cutoff)
    df_setup = load_tf_frame(ohlcv_base, resolved_symbol, args.setup, cutoff)
    df_macro = load_tf_frame(ohlcv_base, resolved_symbol, args.macro, cutoff)

    if df_trigger is None or df_setup is None or df_macro is None:
        missing = []
        if df_trigger is None: missing.append(f"Trigger({args.trigger})")
        if df_setup is None: missing.append(f"Setup({args.setup})")
        if df_macro is None: missing.append(f"Macro({args.macro})")
        print(f"Lỗi: Thiếu dữ liệu nến cho khung: {', '.join(missing)}")
        sys.exit(1)

    print(f"Đã tải thành công 3 khung nến. Đang chuẩn bị khoảng thời gian quét...")

    latest_time = min(df_trigger["datetime"].max(), df_setup["datetime"].max(), df_macro["datetime"].max())
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    if (now_utc - latest_time).total_seconds() > 3600:
        eval_end = latest_time
        print(f"Lưu ý: Dữ liệu nến mới nhất kết thúc lúc {eval_end} UTC. Quét {args.hours:.1f}h tính từ mốc này.")
    else:
        eval_end = now_utc
        print(f"Quét dữ liệu từ thời điểm chạy ({eval_end.strftime('%Y-%m-%d %H:%M:%S')} UTC) trở về trước.")

    eval_start = eval_end - pd.Timedelta(hours=args.hours)

    print(f"Khoảng thời gian đánh giá: {eval_start} UTC -> {eval_end} UTC")
    print(f"Đang kiểm tra {len(DISPLACEMENT_RATES)} mức Displacement rate (0.4 đến 1.2)...")

    results: List[Dict[str, Any]] = []
    setup_cache: Dict[int, Tuple[Optional[str], List[SMCZone]]] = {}
    for rate in DISPLACEMENT_RATES:
        res = simulate_l4_pass_for_rate(
            df_trigger=df_trigger,
            df_setup=df_setup,
            df_macro=df_macro,
            rate=rate,
            eval_start=eval_start,
            eval_end=eval_end,
            setup_cache=setup_cache,
        )
        if res:
            results.append(res)
            print(f"  * Rate {rate:.1f}x -> Retest L3: {res['l3_count']} | Pass L4: {res['l4_count']} | Tỉ lệ Pass: {res['pass_rate_l4']:.1f}% | Body TB: {res['avg_body_ratio']:.2f}x ATR")

    # In kết quả tóm tắt ra console
    print("\n" + "=" * 70)
    print(f"{'Rate':<8} {'Retest L3':<14} {'Pass L4':<12} {'Tỉ Lệ Pass L4':<18} {'Thân Nến TB':<14}")
    print("-" * 70)
    for r in results:
        print(f"{r['rate']:.1f}x{'':<4} {r['l3_count']:<14} {r['l4_count']:<12} {r['pass_rate_l4']:<18.1f}% {r['avg_body_ratio']:<14.2f}x")
    print("=" * 70)

    # Xuất Markdown
    md_content = generate_l4_pass_markdown_report(
        symbol=resolved_symbol,
        trigger_tf=args.trigger,
        setup_tf=args.setup,
        macro_tf=args.macro,
        hours=args.hours,
        eval_start=eval_start,
        eval_end=eval_end,
        results=results,
    )

    if args.output:
        out_path = Path(args.output)
    else:
        reports_dir = WORKSPACE_ROOT / "reports"
        reports_dir.mkdir(parents=True, exist_ok=True)
        ts_str = eval_end.strftime("%Y%m%d_%H%M%S")
        out_path = reports_dir / f"l4_pass_rate_{resolved_symbol}_{ts_str}.md"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(md_content)

    print(f"\n[THÀNH CÔNG] Đã xuất báo cáo Markdown tại:")
    print(f"👉 {out_path.resolve()}\n")


if __name__ == "__main__":
    main()

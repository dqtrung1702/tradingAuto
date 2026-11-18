"""Script ra soát và đánh giá các cặp khung thời gian Trigger / Setup cho chiến lược SMC.
Thống kê số lần pass L3 (Retest Zone) và L4 (MSS & Displacement) trong khoảng thời gian N giờ
từ thời điểm chạy script trở về trước.

Tham số đầu vào:
  - symbol: Mã giao dịch (vd: btcusdc, xauusd, XAUUSDC, ...)
  - --hours / -H: Số giờ quét ngược về trước (mặc định: 4 giờ)
  - --output / -o: Đường dẫn file markdown kết quả (mặc định: reports/smc_eval_{symbol}_{timestamp}.md)
  - --top: Số cặp top đầu hiển thị chi tiết (mặc định: 10)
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
    "3m": "3min",
    "9m": "9min",
    "15m": "15min",
    "30m": "30min",
    "1m": "1min",
    "2m": "2min",
    "4m": "4min",
    "5m": "5min",
    "6m": "6min",
    "10m": "10min",
    "12m": "12min",
    "20m": "20min",
    "45m": "45min",
}

DEFAULT_PAIRS: List[Tuple[str, str]] = [
    # Scalping 1m
    ("1min", "3min"),
    ("1min", "5min"),
    ("1min", "9min"),
    ("1min", "15min"),
    # Scalping 2m
    ("2min", "5min"),
    ("2min", "6min"),
    ("2min", "10min"),
    ("2min", "15min"),
    # Scalping 3m
    ("3min", "9min"),
    ("3min", "12min"),
    ("3min", "15min"),
    ("3min", "30min"),
    # Scalping 4m & 5m
    ("4min", "12min"),
    ("4min", "20min"),
    ("5min", "15min"),
    ("5min", "20min"),
    ("5min", "30min"),
    ("5min", "1h"),
    # Intraday 6m - 10m
    ("6min", "20min"),
    ("6min", "30min"),
    ("9min", "20min"),
    ("9min", "30min"),
    ("9min", "45min"),
    ("9min", "1h"),
    ("10min", "30min"),
    ("10min", "1h"),
    # Intraday 12m - 15m
    ("12min", "45min"),
    ("15min", "45min"),
    ("15min", "1h"),
    ("15min", "2h"),
    # Swing 30m
    ("30min", "1h"),
    ("30min", "2h"),
    ("30min", "4h"),
]


@dataclass
class PendingSetup:
    zone: SMCZone
    stage: str  # "candidate" -> "retest"
    retest_at: Optional[pd.Timestamp] = None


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

    # 1. Khớp chính xác
    for s in available_clean:
        if s.upper() == req_clean:
            return s

    # 2. Khớp tiền tố (vd: xauusd -> XAUUSDC, XAUUSDM)
    matches = [s for s in available_clean if s.upper().startswith(req_clean)]
    if matches:
        # Ưu tiên symbol có chữ 'C' ở đuôi nếu có
        for m in matches:
            if m.upper().endswith("C"):
                return m
        return matches[0]

    return req_clean


def load_ohlcv_frames(
    ohlcv_base: Path,
    symbol: str,
    needed_tfs: List[str],
    cutoff_hours: float = 36.0,
) -> Dict[str, pd.DataFrame]:
    """Tải dữ liệu nến của các khung thời gian cần thiết."""
    frames: Dict[str, pd.DataFrame] = {}
    
    for tf in needed_tfs:
        candidates = [
            ohlcv_base / tf / symbol,
            ohlcv_base / tf / f"{symbol}.parquet",
            ohlcv_base / tf / symbol.upper(),
            ohlcv_base / tf / f"{symbol.upper()}.parquet",
        ]
        
        # Thử cả alias
        for alias, std in TF_ALIASES.items():
            if std == tf:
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
            continue

        try:
            df = pd.read_parquet(found_path)
            if df.empty or "datetime" not in df.columns:
                continue
            df["datetime"] = pd.to_datetime(df["datetime"])
            if df["datetime"].dt.tz is not None:
                df["datetime"] = df["datetime"].dt.tz_convert(None)
            df = df.sort_values("datetime").reset_index(drop=True)
            
            # Giữ lại đoạn gần nhất để tối ưu tốc độ
            max_dt = df["datetime"].max()
            if max_dt is not None:
                min_dt = max_dt - pd.Timedelta(hours=cutoff_hours)
                df = df[df["datetime"] >= min_dt].reset_index(drop=True)
                
            delta = pd.Timedelta(minutes=TF_MINUTES.get(tf, 1))
            df["close_time"] = df["datetime"] + delta
            frames[tf] = df
        except Exception as e:
            print(f"Lỗi tải nến {tf} cho {symbol}: {e}")

    return frames


def simulate_pair(
    df_trigger: pd.DataFrame,
    df_setup: pd.DataFrame,
    trigger_tf: str,
    setup_tf: str,
    eval_start: pd.Timestamp,
    eval_end: pd.Timestamp,
    displacement_mult: float = 0.5,
    setup_cache: Optional[Dict[Tuple[str, int], Tuple[Optional[str], List[SMCZone]]]] = None,
) -> Optional[Dict[str, Any]]:
    """Mô phỏng bộ lọc SMC L1 -> L4 cho một cặp Trigger/Setup với bộ nhớ đệm (cache) tăng tốc."""
    if df_trigger.empty or df_setup.empty or len(df_trigger) < 20 or len(df_setup) < 10:
        return None

    # Thời gian bắt đầu mô phỏng sớm hơn để warmup bias & zone
    sim_start = eval_start - pd.Timedelta(hours=4.0)
    trig_indices = df_trigger[df_trigger["datetime"] >= sim_start].index
    if len(trig_indices) == 0:
        return None

    setup_state: Optional[PendingSetup] = None
    l3_events: List[Dict[str, Any]] = []
    l4_events: List[str] = []

    last_setup_len = -1
    cached_bias: Optional[str] = None
    cached_eligible_zones: List[SMCZone] = []

    setup_close_times = pd.to_datetime(df_setup["close_time"]).values.astype("int64")

    for idx in trig_indices:
        trig_bar = df_trigger.iloc[idx]
        trig_time = pd.Timestamp(trig_bar["datetime"])
        trig_close_time = pd.Timestamp(trig_bar["close_time"])
        trig_close_ns = trig_close_time.value

        # Chỉ sử dụng các nến Setup đã đóng trước hoặc bằng thời điểm nến Trigger đóng
        n_closed_setup = int(np.searchsorted(setup_close_times, trig_close_ns, side="right"))
        if n_closed_setup < 5:
            continue

        # 1. & 2. Cập nhật Bias (L1) và Zones (L2) khi có nến Setup mới đóng (tận dụng cache liên cặp)
        if n_closed_setup != last_setup_len:
            last_setup_len = n_closed_setup
            cache_key = (setup_tf, n_closed_setup)
            if setup_cache is not None and cache_key in setup_cache:
                cached_bias, cached_eligible_zones = setup_cache[cache_key]
            else:
                setup_bars = df_setup.iloc[:n_closed_setup]
                last_setup = setup_bars.iloc[-1]
                last_setup_time = pd.Timestamp(last_setup["datetime"])
                bias = determine_structure_bias(setup_bars)
                if bias is None and n_closed_setup >= 20:
                    ema20 = setup_bars["close"].ewm(span=20).mean().iloc[-1]
                    ema50 = setup_bars["close"].ewm(span=50).mean().iloc[-1]
                    last_c = float(last_setup["close"])
                    if last_c < ema50 and ema20 < ema50:
                        bias = "sell"
                    elif last_c > ema50 and ema20 > ema50:
                        bias = "buy"
                cached_bias = bias

                if bias is not None:
                    zones = find_order_blocks(setup_bars, bias) + find_fvgs(setup_bars, bias)
                    cached_eligible_zones = [
                        z for z in zones
                        if z.side == bias
                        and pd.Timestamp(z.formed_at) < last_setup_time
                        and not (
                            (z.side == "buy" and float(last_setup["close"]) < z.lower)
                            or (z.side == "sell" and float(last_setup["close"]) > z.upper)
                        )
                    ]
                else:
                    cached_eligible_zones = []

                if setup_cache is not None:
                    setup_cache[cache_key] = (cached_bias, cached_eligible_zones)

        # Hủy setup nếu giá vi phạm vùng hoặc bias đổi chiều
        if setup_state is not None:
            zone = setup_state.zone
            invalidated = (
                (zone.side == "buy" and float(trig_bar["close"]) < zone.lower)
                or (zone.side == "sell" and float(trig_bar["close"]) > zone.upper)
            )
            if invalidated or (cached_bias is not None and zone.side != cached_bias):
                setup_state = None

        # Chọn vùng mới nhất
        if cached_eligible_zones:
            latest_z = max(cached_eligible_zones, key=lambda z: pd.Timestamp(z.formed_at))
            if setup_state is None or pd.Timestamp(latest_z.formed_at) > pd.Timestamp(setup_state.zone.formed_at):
                setup_state = PendingSetup(zone=latest_z, stage="candidate")

        # 3. Kiểm tra Retest (L3)
        if setup_state is not None and setup_state.stage == "candidate":
            zone = setup_state.zone
            if trig_time > pd.Timestamp(zone.formed_at):
                intersects = (float(trig_bar["low"]) <= zone.upper and float(trig_bar["high"]) >= zone.lower)
                if intersects:
                    setup_state.stage = "retest"
                    setup_state.retest_at = trig_time
                    if eval_start <= trig_time <= eval_end:
                        l3_events.append({
                            "time": trig_time,
                            "side": zone.side,
                            "zone": (round(zone.lower, 2), round(zone.upper, 2)),
                            "kind": zone.kind,
                        })

        # 4. Kiểm tra MSS & Displacement (L4)
        if setup_state is not None and setup_state.stage == "retest" and setup_state.retest_at is not None:
            if trig_close_time > setup_state.retest_at:
                sub_trig = df_trigger.iloc[max(0, idx - 40) : idx + 1]
                if has_mss_displacement(sub_trig, setup_state.zone.side, displacement_atr=displacement_mult):
                    if eval_start <= trig_time <= eval_end:
                        l4_events.append(setup_state.zone.side)
                    setup_state = None

    return {
        "trigger": trigger_tf,
        "setup": setup_tf,
        "l3_count": len(l3_events),
        "l4_count": len(l4_events),
        "l3_events": l3_events,
        "l4_events": l4_events,
        "eval_start": eval_start,
        "eval_end": eval_end,
    }


def generate_markdown_report(
    symbol: str,
    eval_start: pd.Timestamp,
    eval_end: pd.Timestamp,
    hours: float,
    results: List[Dict[str, Any]],
    top_n: int = 10,
) -> str:
    """Tạo nội dung báo cáo định dạng Markdown."""
    now_utc = datetime.now(timezone.utc)
    now_vn = now_utc + timedelta(hours=7)
    
    start_utc_str = eval_start.strftime("%Y-%m-%d %H:%M:%S UTC")
    end_utc_str = eval_end.strftime("%Y-%m-%d %H:%M:%S UTC")
    start_vn_str = (eval_start + pd.Timedelta(hours=7)).strftime("%Y-%m-%d %H:%M:%S")
    end_vn_str = (eval_end + pd.Timedelta(hours=7)).strftime("%Y-%m-%d %H:%M:%S")

    total_pairs = len(results)
    pairs_with_l4 = sum(1 for r in results if r["l4_count"] > 0)
    pairs_with_l3 = sum(1 for r in results if r["l3_count"] > 0)
    total_l4_signals = sum(r["l4_count"] for r in results)
    total_l3_retests = sum(r["l3_count"] for r in results)

    top_pair = results[0] if results else None

    md = []
    md.append(f"# Báo Cáo Đánh Giá Cặp Khung Thời Gian Trigger / Setup SMC")
    md.append(f"")
    md.append(f"- **Mã giao dịch**: `{symbol}`")
    md.append(f"- **Khoảng thời gian quét**: `{hours:.1f} giờ`")
    md.append(f"  - **UTC**: `{start_utc_str}` -> `{end_utc_str}`")
    md.append(f"  - **Giờ Việt Nam (GMT+7)**: `{start_vn_str}` -> `{end_vn_str}`")
    md.append(f"- **Thời điểm tạo báo cáo**: `{now_vn.strftime('%Y-%m-%d %H:%M:%S')} (GMT+7)`")
    md.append(f"- **Tổng số cặp khung đã đánh giá**: `{total_pairs}` cặp")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 1. Tóm tắt nhanh
    md.append(f"## 1. Tóm Tắt Nhanh (Executive Summary)")
    md.append(f"")
    if top_pair and top_pair["l4_count"] > 0:
        md.append(f"> [!TIP]")
        md.append(f"> **Cặp tối ưu nhất hiện tại**: **`{top_pair['trigger']} / {top_pair['setup']}`** "
                  f"với **{top_pair['l4_count']} tín hiệu L4** (xác nhận MSS & Displacement) "
                  f"và **{top_pair['l3_count']} lần chạm vùng L3**.")
    else:
        md.append(f"> [!NOTE]")
        md.append(f"> Trong {hours:.1f} giờ qua, thị trường có biên độ dao động thấp hoặc chưa xuất hiện "
                  f"tín hiệu L4 thỏa mãn điều kiện Displacement $\\ge 0.5 \\times \\text{{ATR}}$.")
    md.append(f"")
    md.append(f"- **Số cặp có ít nhất 1 tín hiệu L4**: `{pairs_with_l4} / {total_pairs}` cặp")
    md.append(f"- **Số cặp có ít nhất 1 lần chạm Retest L3**: `{pairs_with_l3} / {total_pairs}` cặp")
    md.append(f"- **Tổng số lượt xuất hiện tín hiệu L4**: `{total_l4_signals}` lần")
    md.append(f"- **Tổng số lượt chạm vùng L3**: `{total_l3_retests}` lần")
    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 2. Bảng xếp hạng chi tiết (đã loại bỏ cột Tỷ lệ TF)
    md.append(f"## 2. Bảng Xếp Hạng Các Cặp Khung Thời Gian (Trigger / Setup)")
    md.append(f"")
    md.append(f"| Hạng | Trigger TF | Setup TF | L3 Passes (Retest) | L4 Passes (MSS & Vào Lệnh) | Tỷ lệ Chuyển Đổi L4/L3 |")
    md.append(f"| :---: | :---: | :---: | :---: | :---: | :---: |")

    for i, r in enumerate(results, start=1):
        conv_rate = f"{(r['l4_count'] / r['l3_count'] * 100):.1f}%" if r["l3_count"] > 0 else "0.0%"
        star = "🥇 " if i == 1 and r["l4_count"] > 0 else ("🥈 " if i == 2 and r["l4_count"] > 0 else ("🥉 " if i == 3 and r["l4_count"] > 0 else ""))
        md.append(f"| {star}{i} | **{r['trigger']}** | **{r['setup']}** | {r['l3_count']} | **{r['l4_count']}** | {conv_rate} |")

    md.append(f"")
    md.append(f"---")
    md.append(f"")

    # 3. Chi tiết các lần chạm Retest L3 của Top 5 cặp (đã bỏ mục 3 nhật ký L4 cũ)
    md.append(f"## 3. Nhật Ký Chạm Vùng L3 (Retest) của Top 5 Cặp")
    md.append(f"")
    for r in results[:5]:
        if r["l3_count"] > 0:
            md.append(f"#### Cặp `{r['trigger']}` / `{r['setup']}` ({r['l3_count']} lần chạm L3)")
            md.append(f"")
            md.append(f"| Thời gian (VN) | Hướng | Vùng Setup | Loại Vùng |")
            md.append(f"| :---: | :---: | :---: | :---: |")
            for ev in r["l3_events"][-8:]:  # Hiển thị tối đa 8 lần gần nhất để tài liệu gọn gàng
                t_vn = (ev["time"] + pd.Timedelta(hours=7)).strftime("%H:%M:%S")
                side_str = "SELL" if ev["side"] == "sell" else "BUY"
                kind_str = "OB" if ev["kind"] == "order_block" else "FVG"
                md.append(f"| {t_vn} | {side_str} | `[{ev['zone'][0]}, {ev['zone'][1]}]` | {kind_str} |")
            if len(r["l3_events"]) > 8:
                md.append(f"| ... | ... | *(còn {len(r['l3_events']) - 8} lần trước đó)* | ... |")
            md.append(f"")

    # 4. Khuyến nghị cấu hình cho bot
    md.append(f"---")
    md.append(f"")
    md.append(f"## 4. Đánh Giá Xu Hướng & Khuyến Nghị Cấu Hình")
    md.append(f"")

    # Đếm số lệnh BUY/SELL trong tất cả các tín hiệu L4
    all_l4_sides = [side for r in results for side in r["l4_events"]]
    sell_count = sum(1 for s in all_l4_sides if s == "sell")
    buy_count = sum(1 for s in all_l4_sides if s == "buy")

    if sell_count > buy_count:
        trend_obs = f"Thị trường đang có xu hướng **GIẢM (BEARISH)** áp đảo ({sell_count} tín hiệu SELL vs {buy_count} tín hiệu BUY)."
    elif buy_count > sell_count:
        trend_obs = f"Thị trường đang có xu hướng **TĂNG (BULLISH)** áp đảo ({buy_count} tín hiệu BUY vs {sell_count} tín hiệu SELL)."
    else:
        trend_obs = f"Thị trường đang trong trạng thái cân bằng hoặc đi ngang (Sideway)."

    md.append(f"- **Nhận định xu hướng**: {trend_obs}")
    if top_pair:
        md.append(f"- **Cặp Scalping nhanh khuyến nghị**: `{top_pair['trigger']} / {top_pair['setup']}` nếu cần tần suất vào lệnh cao.")
    
    # Tìm cặp Intraday tốt (trigger >= 3m và setup >= 15m)
    intraday_pairs = [r for r in results if TF_MINUTES.get(r["trigger"], 1) >= 3 and TF_MINUTES.get(r["setup"], 1) >= 15]
    if intraday_pairs:
        top_intra = intraday_pairs[0]
        md.append(f"- **Cặp Intraday / Swing ổn định khuyến nghị**: `{top_intra['trigger']} / {top_intra['setup']}` để lọc bớt nhiễu nến 1 phút.")

    md.append(f"")
    return "\n".join(md)
    sell_count = sum(1 for s in all_l4_sides if s == "sell")
    buy_count = sum(1 for s in all_l4_sides if s == "buy")

    if sell_count > buy_count:
        trend_obs = f"Thị trường đang có xu hướng **GIẢM (BEARISH)** áp đảo ({sell_count} tín hiệu SELL vs {buy_count} tín hiệu BUY)."
    elif buy_count > sell_count:
        trend_obs = f"Thị trường đang có xu hướng **TĂNG (BULLISH)** áp đảo ({buy_count} tín hiệu BUY vs {sell_count} tín hiệu SELL)."
    else:
        trend_obs = f"Thị trường đang trong trạng thái cân bằng hoặc đi ngang (Sideway)."

    md.append(f"- **Nhận định xu hướng**: {trend_obs}")
    if top_pair:
        md.append(f"- **Cặp Scalping nhanh khuyến nghị**: `{top_pair['trigger']} / {top_pair['setup']}` nếu cần tần suất vào lệnh cao.")
    
    # Tìm cặp Intraday tốt (trigger >= 5m hoặc setup >= 15m)
    intraday_pairs = [r for r in results if TF_MINUTES.get(r["trigger"], 1) >= 3 and TF_MINUTES.get(r["setup"], 1) >= 15]
    if intraday_pairs:
        top_intra = intraday_pairs[0]
        md.append(f"- **Cặp Intraday / Swing ổn định khuyến nghị**: `{top_intra['trigger']} / {top_intra['setup']}` để lọc bớt nhiễu nến 1 phút.")

    md.append(f"")
    return "\n".join(md)


def main():
    parser = argparse.ArgumentParser(
        description="Rà soát cặp khung Trigger/Setup SMC pass L3, L4 nhiều nhất trong N giờ gần nhất."
    )
    parser.add_argument("symbol", type=str, help="Mã giao dịch (vd: btcusdc, xauusd, XAUUSDC, ...)")
    parser.add_argument(
        "--hours", "-H", type=float, default=4.0, help="Số giờ quét ngược về trước (mặc định: 4.0)"
    )
    parser.add_argument(
        "--output", "-o", type=str, default=None, help="Đường dẫn file markdown xuất ra (.md)"
    )
    parser.add_argument(
        "--top", type=int, default=10, help="Số cặp hiển thị chi tiết trong báo cáo (mặc định: 10)"
    )
    parser.add_argument(
        "--displacement", type=float, default=0.5, help="Hệ số Displacement ATR cho L4 (mặc định: 0.5)"
    )

    args = parser.parse_args()

    ohlcv_base = WORKSPACE_ROOT / "data" / "ohlcv"
    if not ohlcv_base.exists():
        print(f"Lỗi: Không tìm thấy thư mục dữ liệu OHLCV tại {ohlcv_base}")
        sys.exit(1)

    resolved_symbol = resolve_symbol_path(ohlcv_base, args.symbol)
    print(f"Đang phân tích cho mã giao dịch: '{resolved_symbol}' (từ tham số '{args.symbol}')")

    # Xác định các khung nến cần tải
    needed_tfs = sorted(
        list(set([t for pair in DEFAULT_PAIRS for t in pair])),
        key=lambda x: TF_MINUTES.get(x, 0)
    )

    print(f"Đang tải dữ liệu {len(needed_tfs)} khung thời gian...")
    frames = load_ohlcv_frames(ohlcv_base, resolved_symbol, needed_tfs, cutoff_hours=max(args.hours + 24.0, 48.0))
    if not frames:
        print(f"Lỗi: Không tìm thấy dữ liệu OHLCV cho mã '{resolved_symbol}' trong thư mục data/ohlcv.")
        sys.exit(1)

    print(f"Đã tải thành công {len(frames)} khung thời gian.")

    # Xác định mốc thời gian quét: từ thời điểm chạy script trở về trước
    # Kiểm tra nến mới nhất có trong dữ liệu
    all_max_times = [df["datetime"].max() for df in frames.values() if not df.empty]
    if not all_max_times:
        print("Lỗi: Dữ liệu nến rỗng.")
        sys.exit(1)

    latest_data_time = max(all_max_times)
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    # Nếu dữ liệu nến kết thúc gần với hiện tại (trong vòng 1 giờ), dùng now_utc làm mốc kết thúc
    # Nếu dữ liệu cũ hơn 1 giờ (ví dụ thị trường đóng cửa hoặc offline), lấy mốc nến mới nhất
    if (now_utc - latest_data_time).total_seconds() > 3600:
        eval_end = latest_data_time
        print(f"Lưu ý: Dữ liệu nến mới nhất lúc {eval_end} UTC. Quét 4 giờ từ mốc này trở về trước.")
    else:
        eval_end = now_utc
        print(f"Quét dữ liệu từ thời điểm chạy ({eval_end.strftime('%Y-%m-%d %H:%M:%S')} UTC) trở về trước.")

    eval_start = eval_end - pd.Timedelta(hours=args.hours)

    print(f"\nKhoảng thời gian đánh giá ({args.hours:.1f}h): {eval_start} UTC -> {eval_end} UTC")
    print(f"Đang mô phỏng {len(DEFAULT_PAIRS)} cặp khung thời gian...")

    results: List[Dict[str, Any]] = []
    setup_cache: Dict[Tuple[str, int], Tuple[Optional[str], List[SMCZone]]] = {}
    for trig, setp in DEFAULT_PAIRS:
        if trig not in frames or setp not in frames:
            continue
        res = simulate_pair(
            df_trigger=frames[trig],
            df_setup=frames[setp],
            trigger_tf=trig,
            setup_tf=setp,
            eval_start=eval_start,
            eval_end=eval_end,
            displacement_mult=args.displacement,
            setup_cache=setup_cache,
        )
        if res:
            results.append(res)

    # Sắp xếp theo số lần pass L4 giảm dần, sau đó L3 giảm dần
    results.sort(key=lambda r: (r["l4_count"], r["l3_count"]), reverse=True)

    # In kết quả tóm tắt ra console (đã bỏ cột Tỷ lệ TF)
    print("\n" + "=" * 55)
    print(f"{'Hạng':<5} {'Trigger':<10} {'Setup':<10} {'L3 (Retest)':<14} {'L4 (MSS/Vào)':<15}")
    print("-" * 55)
    for i, r in enumerate(results, start=1):
        print(f"{i:<5} {r['trigger']:<10} {r['setup']:<10} {r['l3_count']:<14} {r['l4_count']:<15}")
    print("=" * 55)

    # Tạo nội dung Markdown
    md_content = generate_markdown_report(
        symbol=resolved_symbol,
        eval_start=eval_start,
        eval_end=eval_end,
        hours=args.hours,
        results=results,
        top_n=args.top,
    )

    # Xác định đường dẫn file Markdown xuất ra
    if args.output:
        out_path = Path(args.output)
    else:
        reports_dir = WORKSPACE_ROOT / "reports"
        reports_dir.mkdir(parents=True, exist_ok=True)
        ts_str = eval_end.strftime("%Y%m%d_%H%M%S")
        out_path = reports_dir / f"smc_eval_{resolved_symbol}_{ts_str}.md"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(md_content)

    print(f"\n[THÀNH CÔNG] Đã xuất báo cáo Markdown tại:")
    print(f"👉 {out_path.resolve()}\n")


if __name__ == "__main__":
    main()

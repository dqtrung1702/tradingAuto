"""Cấu hình Hằng số Lõi Chiến lược SMC (Luồng 1 V2 + Luồng 2 V3) & Quy tắc Quản trị Tự Tinh Chỉnh (Tuning Governance).

Nguồn chuẩn duy nhất (Single Source of Truth) dùng chung cho:
  - Live/Paper Engine (`app/smc_auto.py`, `app/smc_strategy.py`)
  - Pipeline Tự Tinh Chỉnh & Kiểm định (`scripts/tuning_common.py`, `scripts/tuning_build_dataset.py`, `scripts/tuning_report.py`)
"""

from __future__ import annotations

from typing import Any

# Phiên bản cấu trúc Dataset ứng viên (tăng số này khi thay đổi logic tạo ứng viên hoặc SL/TP)
BUILDER_VERSION: int = 30

# ============================================================================
# 1. THAM SỐ LÕI LUỒNG 1 V2 (3-ZONE INSTITUTIONAL POI STACK + MSS/SFP)
# ============================================================================
L1_POI_STACK_SIZE: int = 3               # Tối đa 2 vùng Decisional gần nhất + 1 vùng Extreme Origin chân sóng
L1_MAX_PRIOR_TOUCHES: int = 2            # Cho phép retest lần 1-2 (chống overfit xóa vùng cầu/cung tốt)
L1_REJECT_DEEP_MITIGATED: bool = False   # Không xóa sớm vùng mới chớm qua 50% CE nếu chưa đóng thủng biên xa
L1_DISCOUNT_PULLBACK_CAP: float = 0.55   # Đón sóng hồi ngược pha Setup/Macro khi POI nằm ở <= 55% biên độ 45 nến
L1_MAX_CHASE_ATR: float = 3.5            # Cấm mua/bán đuổi khi giá đóng nến xác nhận đã rời xa mép POI > 3.5x ATR_trig
L1_EXPIRE_RUNAWAY_ATR: float = 4.5       # Hủy trạng thái retest cũ khi giá chạy xa > 4.5x ATR_trig khỏi POI
L1_RETEST_BREATHING_ATR: float = 0.35    # Dung sai chớm mép POI 0.35x ATR_trig chống hụt kèo do lệch spread
L1_SFP_NEAR_POI_ATR: float = 0.60        # Tín hiệu SFP nội vùng L1 phải đóng nến cùng chiều & cách mép POI <= 0.6x ATR
LIVE_SFP_TRIGGER: tuple[float, float] = (1.0, 1.5)  # (max_penetration_atr, min_wick_body_ratio) cho SFP nội vùng L1
L1_ALLOW_SFP_WITHOUT_MSS: bool = False   # Khóa cứng cửa hậu vào L1 bằng râu mỏng (0.03-0.14 ATR) khi chưa phá cấu trúc MSS
L1_MAX_MSS_BODY_ATR: float = 1.65        # Chống khớp Market đuổi ở chóp nến MSS dãn biên cạn lực (> 1.65x ATR)

# ============================================================================
# 2. THAM SỐ LÕI LUỒNG 2 V3 (BEHAVIORAL LIQUIDITY SWEEP & CANDIDATE QUEUE)
# ============================================================================
ENABLE_LUONG_2: bool = True              # Công tắc tổng Luồng 2 (True = bật Luồng 2)
FLOW_PAPER_INITIAL_BALANCE: float = 4000.0  # Vốn ảo khởi tạo (USC) chung cho các tài khoản Paper cô lập theo từng luồng/mã
L1_PAPER_DB_PATH: str = "data/l1_paper_trading.sqlite3"  # Mẫu đường dẫn SQLite Paper cô lập cho L1/B1
L2_PAPER_MODE: bool = True               # Giữ tương thích ngược; chế độ Paper/Live do từng luồng tự quyết định độc lập
L2_PAPER_DB_PATH: str = "data/l2_paper_trading.sqlite3"  # Mẫu đường dẫn SQLite Paper cô lập cho L2/B2
L2_PAPER_INITIAL_BALANCE: float = FLOW_PAPER_INITIAL_BALANCE
MIN_SWEEP_PENETRATION_ATR: float = 0.025 # Độ xuyên quét tối thiểu (>= 0.025x ATR), loại bỏ chạm hờ nhiễu vi mô (0.0003-0.008x)
MAX_COUNTER_EXT_POOL_SCORE: float = 3.15 # Trần điểm gốc mỏ ngoại lai khi ngược cấu trúc Setup (không cho đè phạt -1.0đ 1h_counter)
DEFAULT_MIN_POOL_SCORE: float = 2.5      # Ngưỡng điểm hợp lưu mỏ thanh khoản cơ sở mặc định
HIGH_CONVICTION_L2_SCORE: float = 3.4    # Khi L1 và L2 nổ cùng nến: L2 >= 3.4đ được ưu tiên trước L1
MIN_OPPOSING_RR: float = 1.3             # Vùng ngọt tối thiểu cho Opposing Liquidity Pool TP (1.3R)
MAX_OPPOSING_RR: float = 2.0             # Trần tối đa cho Opposing Liquidity Pool TP (2.0R, chống đẩy TP quá tầm với)
PRIMARY_RR: float = 1.6                  # Mục tiêu R:R chuẩn mặc định Intraday (hạ từ 1.8R -> 1.6R giúp cán TP dứt điểm)
RR_LEVELS: tuple[float, ...] = (1.5, 1.6, 2.0)

# ============================================================================
# 3. KHIÊN CHỐNG BẪY VI CẤU TRÚC 24/7 (SMART ANTI-TRAP SHIELD)
# ============================================================================
# Khung giờ giãn spread giao phiên New York Close -> Asian Early Open: 21:00 - 00:29 UTC (04:00 - 07:30 GMT+7)
DEAD_ROLLOVER_START_HOUR_UTC: int = 21
DEAD_ROLLOVER_END_HOUR_UTC: int = 0
DEAD_ROLLOVER_END_MINUTE_UTC: int = 30
# Cửa sổ phiên Âu–Mỹ mở sớm 1 tiếng tiền-London: 06:00 - 20:00 UTC (13:00 - 03:00 GMT+7)
LONDON_NY_SESSION_START_HOUR_UTC: int = 6
LONDON_NY_SESSION_END_HOUR_UTC: int = 20
BTC_SAME_SIDE_SL_COOLDOWN_HOURS: float = 0.0

# ============================================================================
# 4. BỘ PRESET ĐA KHUNG THỜI GIAN CHUẨN (HYBRID MULTI-TIMEFRAME PRESETS)
# ============================================================================
TIMEFRAME_PRESETS: dict[str, dict[str, str]] = {
    "3m_9m_1h": {
        "label": "3m - 9m - 1h (Medium Scalp - Mặc định)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
    "1m_5m_15m": {
        "label": "1m - 5m - 15m (Fast Scalp)",
        "trigger": "1min",
        "setup": "5min",
        "macro": "15min",
    },
    "5m_15m_1h": {
        "label": "5m - 15m - 1h (Smart Scalp)",
        "trigger": "5min",
        "setup": "15min",
        "macro": "1h",
    },
    "5m_15m_4h": {
        "label": "5m - 15m - 4h (Standard Intraday)",
        "trigger": "5min",
        "setup": "15min",
        "macro": "4h",
    },
    "5m_1h_4h": {
        "label": "5m - 1h - 4h (BTC Fast Retest)",
        "trigger": "5min",
        "setup": "1h",
        "macro": "4h",
    },
    "9m_20m_4h": {
        "label": "9m - 20m - 4h (Swing Scalp)",
        "trigger": "9min",
        "setup": "20min",
        "macro": "4h",
    },
    "9m_45m_3h": {
        "label": "9m - 45m - 3h (Fast Intraday)",
        "trigger": "9min",
        "setup": "45min",
        "macro": "3h",
    },
    "15m_1h_4h": {
        "label": "15m - 1h - 4h (Swing Trend)",
        "trigger": "15min",
        "setup": "1h",
        "macro": "4h",
    },
    "1h_4h_1d": {
        "label": "1h - 4h - 1d (Macro Swing)",
        "trigger": "1h",
        "setup": "4h",
        "macro": "1d",
    },
    "custom": {
        "label": "Tùy chỉnh (Custom)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
}

# ============================================================================
# 5. QUY TẮC QUẢN TRỊ TỰ TINH CHỈNH HÀNG NGÀY (7 HARD GATES — ANTI-OVERFIT)
# ============================================================================
DEFAULT_TUNING_WINDOW_DAYS: int = 14
SPECIALIZED_15M_TUNING_WINDOW_DAYS: int = 28
MAX_HOLD_BARS_15M: int = 144

TUNING_RULES: dict[str, Any] = {
    "window_days": DEFAULT_TUNING_WINDOW_DAYS,
    "min_trading_days": 9.0,       # >= 9.0 ngày giao dịch thực tế trong 2 tuần
    "min_trades": 12,              # tối thiểu 12 lệnh gộp đóng trong 2 tuần
    "min_flow_trades": 8,          # tối thiểu 8 lệnh riêng của Luồng 1 hoặc Luồng 2 khi xét cải thiện chuyên biệt
    "min_affected_trades": 3,      # tham số mới phải thực sự làm thay đổi >= 3 lệnh so với live
    "min_delta_exp_r": 0.12,       # kỳ vọng trung bình gộp tăng >= +0.12R/lệnh
    "min_delta_flow_exp_r": 0.15,  # hoặc kỳ vọng riêng của đúng luồng (L1/L2) tăng >= +0.15R/lệnh
    "min_delta_sum_r": 1.5,        # tổng R ròng trong 2 tuần tăng >= +1.5R (cấm cắt lệnh làm tụt tổng R)
    "half_tolerance_r": 0.05,      # cả tuần đầu lẫn tuần sau không kém live quá 0.05R
    "min_better_days": 2,          # cải thiện trên ít nhất 2 ngày khác nhau VÀ ngày tốt > ngày xấu
    "cooldown_days": 3,            # không chỉnh lại cùng (symbol, param) trong vòng 3 ngày
    "max_changes_per_flow": 1,
    "max_changes_per_run": 2,
    "block_creeping_sl_candidates": True,
    "enable_sl_decay_recovery": True,
    "decay_recovery_min_delta_sum_r": 0.75,
    "decay_recovery_min_delta_exp_r": 0.05,
    "decay_recovery_min_delta_flow_exp_r": 0.08,
    "decay_recovery_min_specialized_delta_exp_r": 0.06,
    "decay_recovery_min_affected_trades": 2,
    "decay_recovery_min_tail_sl_drop_pct": 15.0,
    "decay_recovery_min_h2_gain_r": 0.08,
    "decay_recovery_max_h1_drop_r": 0.15,
    "decay_recovery_min_oos_exp_gain_r": 0.10,
    "decay_recovery_min_oos_sum_gain_r": 0.60,
    "step_limit": {
        "displacement_mult": 0.2,
        "max_penetration_atr": 0.2,
        "min_wick_body_ratio": 0.3,
        "eqh_tolerance_atr": 0.04,
        "swing_left": 1,
    },
}

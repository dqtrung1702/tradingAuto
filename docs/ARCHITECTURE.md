# ARCHITECTURE - KIẾN TRÚC KỸ THUẬT & CHUỖI CỔNG LỌC HỆ THỐNG

> **Dự án:** RadarTrading — Kiến trúc SMC Hybrid Đa Khung Thời Gian (`v3.2`).  
> **Mục tiêu:** Đặc tả kiến trúc phần mềm, gói cấu hình trung tâm `app/configs/`, luồng dữ liệu thời gian thực, **chuỗi 6 tầng cổng lọc tín hiệu (Filter Pipeline)** và giao thức liên kết App 1 ↔ App 2.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md) | [RadarTrading_Academic_Whitepaper.md](RadarTrading_Academic_Whitepaper.md)

---

## 1. KIẾN TRÚC TỔNG THỂ HỆ THỐNG (SYSTEM TOPOLOGY)

Hệ thống vận hành tập trung trên kiến trúc **FastAPI WebApp (`app/main.py`)** kết hợp **Bộ Script Tự Động Hóa Định Lượng (`scripts/`)**, cùng tham chiếu về **Gói Cấu Hình Chuẩn Duy Nhất (`app/configs/`)**:
- **WebApp Runtime (`app/main.py`):** Động cơ thu thập tick MT5, các cá thể luồng SMC độc lập gom nhóm theo mã, quản lý Plan & Lịch Kinh Tế trực quan (`app/econ_calendar.py`), khớp lệnh Paper/Live MT5 và phát cảnh báo Telegram thời gian thực.
- **Quant Automation CLI (`scripts/`):** Các tiến trình tự động hóa chạy theo lịch (cập nhật Plan & Lịch Tin Đỏ 3 phiên/ngày, tự tinh chỉnh tham số 14 ngày lúc `04:00`, kiểm toán chiến lược hàng tháng ngày `01`).

```mermaid
flowchart TD
    subgraph Config_SSOT ["0. SINGLE SOURCE OF TRUTH (app/configs/)"]
        CFG1["symbol_profiles.py (5 Mã, TF, L1/L2)"]
        CFG2["plan_profiles.py (Plan, Phiên, Min Score)"]
        CFG3["risk_profiles.py (SL/TP Clamp, BE, Sizing)"]
        CFG4["macro_calendar_config.py (Fed/BoE/ECB/BoJ)"]
        CFG5["strategy_constants.py (L1 Stack, 7 Gates)"]
    end

    subgraph Data_Layer ["1. DATA INGESTION & STORAGE"]
        MT5["MetaTrader 5 Terminal"] -->|"Realtime Bid/Ask & OHLCV"| MktSvc["app/market_data.py + ingestion.py"]
        MktSvc -->|"1s Extreme Downsample"| TickStore["data/parquet_ticks/"]
        MktSvc -->|"23 Timeframes incl. 9m/45m/3h"| OhlcvStore["data/ohlcv/ (ParquetOHLCVStore)"]
    end

    subgraph Core_SMC ["2. ISOLATED 5-SYMBOL SMC ENGINE (app/smc_auto.py)"]
        OhlcvStore --> DQ["smc_data_quality.py (Clean Bar Filter)"]
        DQ --> Mgr["SMCAutoManager (5 Isolated Symbol Engines)"]
        LiqMap["data/daily_liquidity_map.json (0ms Hot-Reload)"] --> LiqCtx["app/liquidity_context.py"]
        LiqCtx --> Mgr
        CFG1 & CFG2 & CFG3 & CFG5 --> Mgr
    end

    subgraph Risk_Live ["3. EXECUTION & 4-STAGE LIFECYCLE"]
        Mgr -->|"Validated Signal"| Exec["paper_trading.py / live_trading.py"]
        Exec --> RiskMgr["smc_risk.py (BE 1.2R, Partial 50% + Runner, Lock 38%)"]
        RiskMgr --> SQLite[("data/paper_trading.sqlite3")]
        Exec --> Tg["app/notifier.py (Multi-Channel Telegram)"]
    end

    subgraph Quant_CLI ["4. QUANT AUTOMATION SCRIPTS & BRIDGE API"]
        App2["scripts/tuning_*.py + build_daily_liquidity_map.py"] <-->|"/api/bridge/*"| Bridge["app/bridge_api.py"]
        CFG1 & CFG2 & CFG3 & CFG4 & CFG5 --> App2
        App2 -->|"06:30 / 13:30 / 18:30"| LiqMap
    end
```

---

## 2. GÓI CẤU HÌNH TRUNG TÂM (`app/configs/` & `configs/`)

Mọi hằng số nghiệp vụ được tách khỏi mã thực thi thành 5 module độc lập:

| Module | Vai trò Kỹ thuật |
| :--- | :--- |
| [`app/configs/symbol_profiles.py`](../app/configs/symbol_profiles.py) | Định nghĩa `LIVE_SYMBOLS = ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc")`, bộ khung `trigger/setup/macro`, cờ `enable_luong_1`, `is_24_7`, `enable_fvg_inducement_shield`, `weekend_require_mss`. |
| [`app/configs/plan_profiles.py`](../app/configs/plan_profiles.py) | Định nghĩa `SymbolPlanProfile` riêng cho từng mã (`mid_swing_tf`, `dealing_range_macro_tf/setup_tf`, `enable_daily_anchor`, trọng số phiên `Tokyo/London/NY/US ETF`, `base_min_pool_score`, `weekend_min_pool_score`) + hỗ trợ ghi đè nóng từ `configs/symbol_plan_overrides.json`. |
| [`app/configs/risk_profiles.py`](../app/configs/risk_profiles.py) | Định nghĩa `SymbolRiskProfile` (`abs_min_dist`, `min_dist`, `atr_floor_mult`, `max_dist`, `tp_floor`, `tp_ceiling`, `be_offset`), trần `1` lệnh mở mỗi luồng (các luồng độc lập, không trần tổng), lỗ phiên `8%`, nới trần Phiên Mỹ `1.25x`. Dùng chung 100% giữa `smc_auto.py`, `live_trading.py` và `tuning_common.py`. |
| [`app/configs/macro_calendar_config.py`](../app/configs/macro_calendar_config.py) | Danh mục tiền tệ và bộ từ khóa Tin Đỏ Tier-1 đầy đủ cho Mỹ (`Fed/FOMC/NFP/CPI`), Anh (`BoE/MPC/Bailey`), Âu (`ECB/Lagarde`), Nhật (`BoJ/Ueda`) cùng tham số `Pre-News Shield (+0.35R)`. |
| [`app/configs/strategy_constants.py`](../app/configs/strategy_constants.py) | Hằng số lõi Luồng 1 V2 (`L1_POI_STACK_SIZE=3`, `L1_MAX_PRIOR_TOUCHES=2`, `L1_MAX_CHASE_ATR=3.5`, `L1_EXPIRE_RUNAWAY_ATR=4.5`, `L1_RETEST_BREATHING_ATR=0.35`, `L1_ALLOW_SFP_WITHOUT_MSS=False`), Luồng 2 V3 (`HIGH_CONVICTION_L2_SCORE=3.4`, `PRIMARY_RR=1.6`, `OPPOSING_RR=[1.3, 2.0]`), giờ Rollover (`21:00–00:29 UTC`) và `TUNING_RULES` (`BUILDER_VERSION=18`). |
| [`app/experimental_flows.py`](../app/experimental_flows.py) | `ExperimentalFlowManager` điều phối tách biệt **6 luồng XAUUSDc (`L4, L5, L7, L8, L9, L10` — `configs/experimental_flows_config.json`)** và **3 luồng BTCUSDc (`B3, B4, B5` — `configs/btc_flows_config.json`)**, chạy `live_mode=True` qua `LiveMT5TradingService` với DB Paper dự phòng riêng từng luồng. |

---

## 3. ĐẶC TẢ TOÀN DIỆN CHUỖI 6 TẦNG CỔNG LỌC TÍN HIỆU (COMPLETE FILTER PIPELINE)

Mỗi khi một cây nến `Trigger_TF` đóng cửa hoàn tất, dữ liệu phải đi qua tuần tự **6 tầng lọc nghiêm ngặt** trước khi được phép phát lệnh ra sàn:

```
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│                     CHUỖI 6 TẦNG CỔNG LỌC ĐỊNH LƯỢNG (FILTER FUNNEL)                     │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 1 — CHẤT LƯỢNG DỮ LIỆU & ĐỒNG BỘ NẾN ĐÓNG (smc_data_quality.py)                     │
│  • Chỉ đánh giá trên nến ĐÃ ĐÓNG (t_bar + Δ_tf <= t_quote); loại nến rỗng / dị biệt.     │
│  • Đảm bảo đủ >= 14 nến sạch để tính ATR(14) hợp lệ (> 0).                               │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 2 — ĐỊNH HƯỚNG CẤU TRÚC VĨ MÔ (Macro Structure Bias — 4 Cases)                      │
│  • Phân tích 60 nến đóng gần nhất của Macro_TF (4h / 3h / 1h):                           │
│    - HH+HL -> BUY | LH+LL -> SELL | Tam giác nén LH+HL -> KHÓA (None) trừ khi Breakout  │
│    - Loa kèn HH+LL -> Bám theo hướng phá vỡ hoặc cực trị hình thành sau cùng.            │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 3 — PHÁT HIỆN ỨNG VIÊN SONG SONG (L1 V2 & L2 V3 Độc lập — Không Nuốt Lệnh)          │
│  ├─ [Nhánh A] LUỒNG 1 V2 (Bật trên BTC, XAU, GBP | Khóa cứng trên EUR, JPY):             │
│  │   1. Strong OB (body phá >= 1.05 ATR hoặc tạo Imbalance >= 0.10 ATR) & Fresh FVG.     │
│  │   2. Độ tươi: max_prior_touches <= 2, chưa đóng thủng biên xa.                        │
│  │   3. Smart Discount Pullback: nếu Setup ngược Macro, chỉ giữ POI ở <= 55% biên độ.    │
│  │   4. 3-Zone Stack: giữ 2 vùng gần nhất + 1 vùng Extreme Origin; dung sai chạm 0.35 ATR│
│  │   5. Chống Đu Đỉnh: hủy retest nếu giá chạy > 4.5 ATR; chặn nếu ChaseDist > 3.5 ATR.  │
│  │   6. Xác nhận Trigger: Bắt buộc nến đóng MSS Displacement (L1_ALLOW_SFP_WITHOUT_MSS=0).│
│  └─ [Nhánh B] LUỒNG 2 V3 (Chạy trên cả 5 mã theo SymbolPlanProfile & bộ khung L2 riêng):  │
│      1. Live Invalidation: tự hủy mọi mỏ persistent_sr=False đã bị nến đóng xuyên thủng. │
│      2. Chấm điểm: S_eff = S_base + 0.5(cluster) ± 1.0(setup_align) + 0.5(body) + 0.3(PD)│
│      3. Ngưỡng động S_min: 3.0đ trên XAU L2/L8 (bỏ HTF Swing), 2.5đ cơ sở (T7-CN 3.0đ),  │
│         3.05–3.25đ (trong Avoid Zone lệch pha), 3.50đ (Bank Holiday).                    │
│      4. Hình học râu quét: 0 < Pen <= max_pen * ATR VÀ (Wick/Body >= min_wick | >=35% Rng)│
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 4 — HÀNG ĐỢI ƯU TIÊN & KHIÊN CHỐNG BẪY VI CẤU TRÚC (Candidate Queue & Anti-Trap)    │
│  • Xếp hàng: nếu cả L1 & L2 nổ cùng nến -> L2 >= 3.4đ xếp trước, ngược lại L1 xếp trước. │
│  • Cổng Tường Tháng (riêng L1): chặn nếu đâm sát PMH/PML còn nguyên vẹn < 0.6R.          │
│  • Khiên Anti-Trap 24/7 (smc_strategy.py::check_smart_antitrap_shield):                  │
│    1. dead_rollover_session : Khóa cứng 21:00 – 00:29 UTC (04:00 – 07:30 GMT+7).         │
│    2. weekend_crypto_no_mss : Thứ 7 & CN trên BTC cấm L1 vào bằng SFP thiếu nến MSS.     │
│    3. weak_doji_vs_impulse  : Chặn nến ngược màu / Doji (<0.08 ATR) cản tàu (>=0.65 ATR).│
│    4. fvg_inducement_under_ob: Chặn FVG nông nằm <=3 ATR trước OB lớn mà SL lọt lòng OB  │
│       (bật trên BTC/GBP, miễn trừ trên XAU). Nếu ứng viên 1 trượt -> xét tiếp ứng viên 2!│
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 5 — ĐỊNH HÌNH SL/TP ĐỘNG, NEO 50% CE & ĐÓN ĐẦU CẢN HTF (Clamping & Front-Run)       │
│  • Vùng OB/FVG dày > 1.5x ATR_trig tự động neo SL qua trung điểm 50% CE thay vì biên xa. │
│  • SL cấu trúc + min(buffer, 0.6 ATR), kẹp trần ATR động (2.2x L1 / 1.8x L2; riêng L8    │
│    3min dùng dải [12..25]), nới x1.25 trong Phiên Mỹ (14:00–21:00 UTC).                  │
│  • TP: Opposing Pool [1.3R, 2.0R] (<= 2.5x ATR_trig) hoặc mặc định 1.6R, kẹp [tp_floor,  │
│    tp_ceil]; kéo TP đón đầu 0.15 ATR trước cản cứng HTF trên toàn bộ các luồng (>=1.2R). │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 6 — CỔNG AN TOÀN VẬN HÀNH TRƯỚC KHỚP LỆNH (_entry_gate_reason)                      │
│  1. Báo giá tươi <= 15.0s & kết nối MT5 sẵn sàng.                                        │
│  2. Khiên Tin Đỏ (check_news_blackout): không nằm trong cửa sổ khóa tin của đồng tiền đó.│
│  3. Cô lập vị thế: tách biệt theo origin (auto_smc, auto_l2, auto_l4..auto_l10, manual). │
│  4. Sức khỏe tài khoản: Session Loss 8% & Circuit Breaker: đang TẠM BYPASS.       │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. CẤU TRÚC LỮU TRỮ DỮ LIỆU (STORAGE & STATE ARCHITECTURE)

1. **`data/paper_trading.sqlite3` (SQLite Transactional Store — `app/paper_store.py`):**
   - `open_positions` & `closed_trades`: Vị thế đang mở và lịch sử giao dịch đã tất toán.
   - `paper_position_owners`: Phân biệt rạch ròi nguồn gốc vị thế (`auto_smc`, `auto_l2`, `auto_l4`..`auto_l10`, `manual`; `auto_scalp` đã đánh dấu deprecated) để cô lập các luồng trên cùng 1 mã và bảo vệ lệnh tay.
   - `paper_symbol_auto_state`: Lưu độc lập cấu hình tham số, ngăn xếp `setup_stack` và trạng thái bật/tắt của từng mã.
2. **`data/daily_liquidity_map.json` (Hot-Reload Liquidity & Macro Plan):**
   - Lưu `key_levels` (`weekly_sr_anchor`, `daily_sr_anchor`, `climax_high/low`, `pmh/pml`, `pwh/pwl`, `pdh/pdl`, `asia/london/ny_high/low`, Swings `3h/1h/4h`), `dealing_range_4h`, `avoid_zones`, `news_blackout_windows`, `thin_liquidity_windows` và bảo toàn 100% các mốc ghim thủ công (`"manual": true`) qua `merge_preserving_manual_plan()`.
3. **`data/ohlcv/` & `data/parquet_ticks/` (Apache Parquet Columnar Store):**
   - Lưu trữ chuỗi thời gian tốc độ cao phục vụ biểu đồ Web, khởi động nóng Engine và kiểm định định lượng.
4. **`data/tuning/` (Quantitative Audit & Walk-Forward Store):**
   - `live_journal.jsonl` (nhật ký tín hiệu & lý do bị cổng chặn), `param_changes.jsonl` (lịch sử đổi tham số & kiểm soát `Cooldown 3 ngày`), `datasets/*_signals.parquet` và `recommendations.json`.

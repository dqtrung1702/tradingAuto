# ARCHITECTURE - KIẾN TRÚC KỸ THUẬT & CHUỖI CỔNG LỌC HỆ THỐNG

> **Dự án:** RadarTrading — Kiến trúc SMC Hybrid Đa Khung Thời Gian (`v4.5` — 7 Mã / 34 Luồng).  
> **Mục tiêu:** Đặc tả kiến trúc phần mềm, gói cấu hình trung tâm `app/configs/`, luồng dữ liệu thời gian thực, **chuỗi 6 tầng cổng lọc tín hiệu (Filter Pipeline)** và giao thức liên kết **WebApp Runtime ↔ Quant CLI Scripts**.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md)

---

## 1. KIẾN TRÚC TỔNG THỂ HỆ THỐNG (SYSTEM TOPOLOGY)

Hệ thống vận hành tập trung trên kiến trúc **FastAPI WebApp (`app/main.py`)** kết hợp **Bộ Script Tự Động Hóa Định Lượng (`scripts/`)**, cùng tham chiếu về **Gói Cấu Hình Chuẩn Duy Nhất (`app/configs/`)**:
- **WebApp Runtime (`app/main.py`):** Động cơ thu thập tick MT5, các cá thể luồng SMC độc lập gom nhóm theo mã, tự động tái tạo Bản đồ Key Liquidity & Lịch Kinh Tế mỗi giờ (`XX:00:05 UTC`, `app/econ_calendar.py`), khớp lệnh Paper/Live MT5 và phát cảnh báo Telegram thời gian thực.
- **Quant Automation CLI & Vector Engine (`scripts/`, `app/vector_core/`, `tools/`):** Các tiến trình tự động hóa chạy theo lịch (Daily Ops lúc `04:00`: Tuning 14/28 ngày + Kiểm toán Parity 24h + Cổng `Paper ⇄ Live` 30d; Kiểm toán chiến lược hàng tháng ngày `01`), bộ tensor/mmap zero-copy (`app/vector_core/*`) và mặt phẳng kiểm soát MCP/Harness (`tools/*`).

```mermaid
flowchart TD
    subgraph Config_SSOT ["0. SINGLE SOURCE OF TRUTH (app/configs/)"]
        CFG1["symbol_profiles.py (7 Mã, TF, L1/L2)"]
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

    subgraph Core_SMC ["2. ISOLATED 7-SYMBOL / 34-FLOW SMC ENGINES (smc_auto.py + experimental_flows.py)"]
        OhlcvStore --> DQ["smc_data_quality.py (Clean Bar Filter)"]
        DQ --> Mgr["ExperimentalFlowManager (34 Unified Peer Flows) + SMCAutoManager (Data & Bar Feed) + BossFlowManager (flow_BOSS)"]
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
        QuantScripts["scripts/tuning_*.py + parity_drift_audit.py + agent_bus.py"] <-->|"/api/bridge/*"| Bridge["app/bridge_api.py"]
        CFG1 & CFG2 & CFG3 & CFG4 & CFG5 --> QuantScripts
        QuantScripts -->|"04:00 daily + 1H in-process"| LiqMap
    end
```

---

## 2. GÓI CẤU HÌNH TRUNG TÂM (`app/configs/` & `configs/`)

Mọi hằng số nghiệp vụ và điều phối luồng được tách khỏi mã thực thi thành **7 module cấu hình chuẩn trong `app/configs/`** cùng bộ điều phối luồng thống nhất:

| Module | Vai trò Kỹ thuật |
| :--- | :--- |
| [`app/configs/env_settings.py`](../app/configs/env_settings.py) | Tham số kết nối hạ tầng (`.env`, MT5, Web host/port, `API_KEY`, `RADAR_REMOTE_PIN`, `BRIDGE_API_KEY`, Telegram Token/Chat ID theo mã, `RETENTION_DAYS`, `PROTECT_MANUAL_POSITIONS`). Re-export tương thích tại [`app/config.py`](../app/config.py). |
| [`app/configs/symbol_specs.py`](../app/configs/symbol_specs.py) | Thông số hợp đồng sàn Exness Cent/USD (`digits`, `tick_size`, `trade_tick_size`, `contract_size`) & chuẩn hóa symbol. Re-export tương thích tại [`app/symbol_specs.py`](../app/symbol_specs.py). |
| [`app/configs/symbol_profiles.py`](../app/configs/symbol_profiles.py) | Định nghĩa `LIVE_SYMBOLS = ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc", "USTECc", "USOILc")`, bộ khung `trigger/setup/macro`, cờ `enable_luong_1`, `enable_luong_2`, `is_24_7`, `enable_fvg_inducement_shield`, `weekend_require_mss`. |
| [`app/configs/plan_profiles.py`](../app/configs/plan_profiles.py) | Định nghĩa `SymbolPlanProfile` riêng cho từng mã (`mid_swing_tf`, `dealing_range_macro_tf/setup_tf`, `enable_daily_anchor`, trọng số phiên `Tokyo/London/NY/US ETF`, `base_min_pool_score`, `weekend_min_pool_score`) + hỗ trợ ghi đè nóng từ `configs/symbol_plan_overrides.json`. |
| [`app/configs/risk_profiles.py`](../app/configs/risk_profiles.py) | Định nghĩa `SymbolRiskProfile` (`abs_min_dist`, `min_dist`, `atr_floor_mult`, `max_dist`, `tp_floor`, `tp_ceiling`, `be_offset`, `ref_price`, `ref_atr_15m`, `min_sl_pct_floor`) + **`resolve_dynamic_sl_tp_bounds` (co giãn SL/TP động theo `Rolling Median ATR_15m` 25d, deadband `±10%` + sàn `% giá`)**, trần `1` lệnh mở mỗi luồng (các luồng độc lập, không trần tổng), ngắt mạch ngày `-3.0R/luồng` trên `XAU/BTC/USTEC/USOIL`, nới trần Phiên Mỹ `1.25x`. |
| [`app/configs/macro_calendar_config.py`](../app/configs/macro_calendar_config.py) | Danh mục tiền tệ và bộ từ khóa Tin Đỏ Tier-1 đầy đủ cho Mỹ (`Fed/FOMC/NFP/CPI/EIA Oil`), Anh (`BoE/MPC/Bailey`), Âu (`ECB/Lagarde`), Nhật (`BoJ/Ueda`) cùng tham số `Pre-News Shield (+0.35R)`. |
| [`app/configs/strategy_constants.py`](../app/configs/strategy_constants.py) | Hằng số lõi Luồng 1 V2 (`L1_POI_STACK_SIZE=3`, `L1_MAX_PRIOR_TOUCHES=2`, `L1_MAX_CHASE_ATR=3.5`, `L1_EXPIRE_RUNAWAY_ATR=4.5`, `L1_RETEST_BREATHING_ATR=0.35`, `L1_ALLOW_SFP_WITHOUT_MSS=False`), Luồng 2 V3 (`HIGH_CONVICTION_L2_SCORE=3.4`, `PRIMARY_RR=1.6`, `OPPOSING_RR=[1.3, 2.0]`), `BTC_SAME_SIDE_SL_COOLDOWN_HOURS=0.0`, giờ Rollover (`21:00–00:29 UTC`) và `TUNING_RULES` (`BUILDER_VERSION=33`, `SPECIALIZED_15M_TUNING_WINDOW_DAYS=28`). |
| [`app/experimental_flows.py`](../app/experimental_flows.py) | `ExperimentalFlowManager` điều phối thống nhất toàn bộ **34 cá thể luồng ngang hàng** gồm **11 luồng XAUUSDc (`X1..X11`)**, **12 luồng BTCUSDc (`B1..B12`)**, **`USTECc T1`**, **3 luồng USOILc (`O1..O3`)**, **3 luồng EURUSDc (`E1..E3`)**, **3 luồng GBPUSDc (`G1, G2, G4`)** và **`USDJPYc J1`** (`SMCAutoEngine` tự động nhường quyền khớp lệnh `X1, X5, B1, G1, E1` cho `ExperimentalFlowManager`); sử dụng singleton **`shared_paper_registry`** tái dùng `(PaperStore, PaperTradingService)` theo DB path và cấu hình lưu tại **`experimental_flow_configs` trong SQLite (`data/paper_trading.sqlite3`)** theo thứ tự `SQLite Override -> JSON Seed (configs/flows_seed.json) -> Code Default (DEFAULT_EXPERIMENTAL_FLOWS)`, mỗi luồng có DB Paper cô lập riêng (`data/<prefix>_<flow_id>_paper_trading.sqlite3`, `initial_balance = 40.0` USD) và hot-reload `5s`. |
| [`app/boss_flow.py`](../app/boss_flow.py) & [`app/position_close_review.py`](../app/position_close_review.py) | `BossFlowManager` vận hành luồng AI đánh giá cấu trúc đa khung độc lập (`flow_BOSS`, prompt [`prompts/AI_Signal_Review.md`](../prompts/AI_Signal_Review.md), API `/api/boss/*`, kích hoạt thủ công `POST /api/flows/{flow_id}/trigger-boss`, harness `tools/boss_review_harness.py` và 3 công cụ MCP `radartrading_boss_*`), lưu DB Paper riêng (`data/boss_paper.db`) và nhật ký `data/boss_reviews.jsonl`. `app/position_close_review.py` đánh giá đóng vị thế mở (`prompts/AI_Position_Close_Review.md`, nhật ký `data/boss_close_reviews.jsonl`, API `/api/positions/evaluate-close*`, `/api/flows/{id}/positions/{pid}/evaluate-close`, `/api/boss/close-reviews*`). |
| [`app/vector_core/`](../app/vector_core/__init__.py) | Lớp tăng tốc định lượng NumPy / Memory-Mapped (`MarketTensor`, `MmapBundle` qua `RADAR_VECTOR_MMAP_DIR`, `VectorFeatureBank`, `EventJumpIndex`, `CanonicalTradeLedger`) phục vụ Backtest True Live-Parity và nghiên cứu lưới đa biến thể zero-copy khớp 1:1 với đường nạp trực tiếp từ Parquet. |

---

## 3. RESOLVER CẤU HÌNH, STORAGE IDENTITY VÀ PARITY CONTRACT

Runtime tạo một `EffectiveConfigSnapshot` tại boundary khởi động từ thứ tự `SQLite → JSON → default`. Snapshot giữ `config_hash`, nguồn từng field và trạng thái `degraded`; Live bị block khi snapshot degraded. Paper, Live và Backtest dùng cùng snapshot cho lookup timeframe và tham số flow trong một phiên chạy.

Each flow được định danh bằng `FlowStorageIdentity(symbol, flow_id, mode, db_path)` qua `app/flow_storage_identity.py` và kiểm tra collision trước khi sử dụng (caller không tự ghép tên file SQLite). Hợp đồng vòng đời chốt lời từng phần / nới TP / khóa lãi phòng thủ (`decide_near_tp_action` trong `app/lifecycle_contract.py`) được dùng chung 1:1 giữa `LiveMT5TradingService`, `PaperTradingService` và `scripts/backtest_live_parity.py`.

Parity audit phân biệt `LOGIC_PARITY_ALERT` với dữ liệu ngoài cửa sổ lưu trữ riêng của từng luồng (`flow_coverage_start_msc`). Backtest event nằm ngoài coverage thực tế của DB luồng đó được gắn `DB_WINDOW_OUT_OF_SCOPE`; chỉ event trong cùng cửa sổ dữ liệu mới là bằng chứng drift cần điều tra.

## 4. ĐẶC TẢ TOÀN DIỆN CHUỖI 6 TẦNG CỔNG LỌC TÍN HIỆU (COMPLETE FILTER PIPELINE)

Mỗi khi một cây nến `Trigger_TF` đóng cửa hoàn tất, dữ liệu phải đi qua tuần tự **6 tầng lọc nghiêm ngặt** trước khi được phép phát lệnh ra sàn:

```
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│                     CHUỖI 6 TẦNG CỔNG LỌC ĐỊNH LƯỢNG (FILTER FUNNEL)                     │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 1 — CHẤT LƯỢNG DỮ LIỆU & ĐỒNG BỘ NẾN ĐÓNG (smc_data_quality.py)                     │
│  • Chỉ đánh giá trên nến ĐÃ ĐÓNG (t_bar + Δ_tf <= t_quote); loại nến rỗng / dị biệt.     │
│  • Đảm bảo đủ >= 14 nến sạch để tính ATR(14) hợp lệ (> 0).                               │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 2 — ĐỊNH HƯỚNG CẤU TRÚC VĨ MÔ & NGỮ CẢNH 7 YẾU TỐ (Macro Structure & MarketContext) │
│  • Phân tích 80 nến đóng gần nhất của Macro_TF (4h / 3h / 2h / 1h / 45min):               │
│    - HH+HL -> BUY | LH+LL -> SELL | Tam giác nén LH+HL -> KHÓA (None) trừ khi Breakout  │
│    - Loa kèn HH+LL -> Bám theo hướng phá vỡ hoặc cực trị hình thành sau cùng.            │
│  • `analyze_market_context()` (smc_strategy.py): Truy vết `TrendOrigin` (320 nến), phân  │
│    loại `TrendPhase` (4 pha) và `LargestAccumulationContext` (hộp chặt <= 2.2 ATR).      │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 3 — PHÁT HIỆN ỨNG VIÊN SONG SONG (L1 V2 & L2 V3 Độc lập — Không Nuốt Lệnh)          │
│  ├─ [Nhánh A] LUỒNG 1 V2 (Bật trên BTC B1, XAU X1, GBP G1 | Khóa trên EUR, JPY, USTEC, USOIL):     │
│  │   1. Strong OB (body phá >= 1.05 ATR hoặc tạo Imbalance >= 0.10 ATR) & Fresh FVG.     │
│  │   2. Độ tươi: max_prior_touches <= 2, chưa đóng thủng biên xa.                        │
│  │   3. Smart Discount Pullback: nếu Setup ngược Macro, chỉ giữ POI ở <= 55% biên độ.    │
│  │   4. 3-Zone Stack: giữ 2 vùng gần nhất + 1 vùng Extreme Origin; dung sai chạm 0.35 ATR│
│  │   5. Chống Đu Đỉnh: hủy retest nếu giá chạy > 4.5 ATR; chặn nếu ChaseDist > 3.5 ATR.  │
│  │   6. Xác nhận Trigger: Bắt buộc nến đóng MSS Displacement (L1_ALLOW_SFP_WITHOUT_MSS=0).│
│  └─ [Nhánh B] LUỒNG 2 V3 (Bật trên XAU X5, EUR E1 | Khóa trên BTC, GBP, JPY, USTEC, USOIL):     │
│      1. Live Invalidation: tự hủy mọi mỏ persistent_sr=False đã bị nến đóng xuyên thủng. │
│      2. Chấm điểm: S_eff = S_base + 0.5(cluster) ± 1.0(setup_align) + 0.5(body) + 0.3(PD)│
│      3. Ngưỡng động S_min: 3.0đ trên XAU X5/X6 (bỏ HTF Swing), 2.5đ cơ sở (T7-CN 3.0đ),  │
│         3.05–3.25đ (trong Avoid Zone lệch pha), 3.50đ (Bank Holiday).                    │
│      4. Hình học râu quét: 0 < Pen <= max_pen * ATR VÀ (Wick/Body >= min_wick | >=35% Rng)│
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 4 — HÀNG ĐỢI ƯU TIÊN, NGỮ CẢNH & KHIÊN CHỐNG BẪY (Queue, MarketContext & Anti-Trap)  │
│  • Cổng Ngữ cảnh (`evaluate_flow_context_gate`): Áp dụng thống nhất cho Luồng 2 (`smc_auto`)│
│    và toàn bộ luồng chuyên biệt (`experimental_flows::_execute_entry`, journal `market_context`)│
│    + xuất telemetry `market_context` trên `/api/...` status.                               │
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
│  • Co giãn biên động theo Rolling Median ATR_15m 25 ngày (2,400 nến, ±10% deadband).     │
│  • Vùng OB/FVG dày > 1.5x ATR_trig tự động neo SL qua trung điểm 50% CE thay vì biên xa. │
│  • SL cấu trúc + min(buffer, 0.6 ATR), kẹp trần ATR động (2.2x L1 / 1.8x L2; riêng X6    │
│    3min dùng dải [12..25]), nới x1.25 trong Phiên Mỹ (14:00–21:00 UTC).                  │
│  • TP: 27 luồng `legacy_rr` (`adjust_tp_for_htf_barriers`, đệm 0.15 ATR, >= 1.2R);       │
│    7 luồng `tiered_clear_path_dol` (`X2, X7, X10, X11, B2, B4, B6`: đệm 0.11 ATR +       │
│    spread/slippage, chặn tường < 0.85R, cổng độc lập RR >= 1.22R, cap 1.90R).            │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ TẦNG 6 — CỔNG AN TOÀN VẬN HÀNH TRƯỚC KHỚP LỆNH (_entry_gate_reason)                      │
│  1. Báo giá tươi <= 15.0s & kết nối MT5 sẵn sàng.                                        │
│  2. Khiên Tin Đỏ (check_news_blackout): không nằm trong cửa sổ khóa tin của đồng tiền đó.│
│  3. Cô lập vị thế: tách biệt theo origin (auto_x*, auto_b*, auto_e*, auto_g*, auto_j1, auto_t1, auto_o*, manual). │
│  4. Sức khỏe tài khoản: Session Loss 8% & Circuit Breaker: đang TẠM BYPASS.       │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 5. CẤU TRÚC LƯU TRỮ DỮ LIỆU (STORAGE & STATE ARCHITECTURE)

1. **`data/paper_trading.sqlite3` (SQLite Transactional Store — `app/paper_store.py`):**
   - `open_positions` & `closed_trades`: Vị thế đang mở và lịch sử giao dịch đã tất toán (kèm index trên `closed_at_msc` / `opened_at_msc` và chuẩn hóa cột tiền tệ `paper_account.currency` / `closed_trades.pnl_currency`).
   - `data/boss_paper.db`, `data/boss_reviews.jsonl` & `data/boss_close_reviews.jsonl`: Kho Paper cô lập và nhật ký đánh giá vào/đóng vị thế của luồng AI độc lập (`app/boss_flow.py` + `app/position_close_review.py`).
   - `paper_position_lifecycle`: Lưu bền vững trạng thái vòng đời 4 nấc (`initial_risk`, `partial_tp_done`, `tp_extensions`, `defensive_locked`) cho cả Paper lẫn Live MT5 để khôi phục 1:1 sau khi restart app, tránh partial-close lặp lại.
   - `paper_position_owners`: Phân biệt rạch ròi nguồn gốc vị thế (`auto_x1`..`auto_x11`, `auto_b1`..`auto_b12`, `auto_e1`..`auto_e3`, `auto_g1`, `auto_g2`, `auto_g4`, `auto_j1`, `auto_t1`, `auto_o1`..`auto_o3`, `flow_BOSS`, `manual`; các nhãn lịch sử `auto_smc`, `auto_l1`, `auto_l2`, `auto_l4`..`auto_l10`, `auto_u1`, `auto_u2`, `auto_scalp` giữ tương thích ngược) để cô lập độc lập 100% các luồng với nhau và với lệnh `manual` (mặc định `protect_manual_positions=False`, luồng nào chỉ tự quản lý vị thế của luồng đó).
   - `paper_symbol_auto_state`: Bảng cấu hình tương thích cho 5 slot lõi (`X1, X5, B1, G1, E1`, tra cứu `LOWER(symbol)`), tự động đồng bộ kép cùng `experimental_flow_configs` khi cập nhật qua `safe_patch.py` / `llm_audit.py`.
   - `experimental_flow_configs`: Single Source of Truth lưu cấu hình JSON từng cá thể của toàn bộ **34 luồng ngang hàng** (`X1..X11`, `B1..B12`, `T1`, `O1..O3`, `E1..E3`, `G1, G2, G4`, `J1`) theo thứ tự ưu tiên thống nhất `SQLite Override -> JSON Seed (configs/flows_seed.json) -> Code Default (DEFAULT_EXPERIMENTAL_FLOWS)`, kèm `updated_at_msc` đơn điệu và cache last-known-good để hot-reload an toàn qua Web UI hoặc CLI.
2. **`data/daily_liquidity_map.json` (Hot-Reload Liquidity & Macro Plan):**
   - Lưu `key_levels` (`weekly_sr_anchor`, `daily_sr_anchor`, `climax_high/low`, `pmh/pml`, `pwh/pwl`, `pdh/pdl`, `asia/london/ny_high/low`, Swings `3h/1h/4h`), `dealing_range_4h`, `avoid_zones`, `news_blackout_windows`, `thin_liquidity_windows` và bảo toàn 100% các mốc ghim thủ công (`"manual": true`) qua `merge_preserving_manual_plan()`. Ghi nguyên tử qua file tạm riêng có khóa đồng thời (`_MAP_WRITE_LOCK` / `_CACHE_LOCK`) và fail-closed HTTP `503` nếu file map hiện có bị hỏng khi thao tác chỉnh sửa thủ công.
3. **`data/ohlcv/` & `data/parquet_ticks/` (Apache Parquet Columnar Store — lưu trữ 732 ngày `RETENTION_DAYS=732`, `DEFAULT_MAX_OHLCV_BARS=1_054_080`):**
   - Lưu trữ chuỗi thời gian tốc độ cao phục vụ biểu đồ Web, khởi động nóng Engine và kiểm định định lượng 732 ngày (`scripts/backfill_1y_mt5.py` kéo đủ 23 khung thời gian + tick; `scripts/purge_old_data.py` dọn dữ liệu quá 732 ngày và giữ tối thiểu 500 nến HTF).
4. **`data/tuning/` (Quantitative Audit, PIT Config Ledger & Walk-Forward Store):**
   - `live_journal.jsonl` (nhật ký tín hiệu & lý do bị cổng chặn), `param_changes.jsonl` (lịch sử đổi tham số CLI & kiểm soát `Cooldown 3 ngày`), `config_ledger.jsonl` (sổ cái cấu hình Point-In-Time do `app/config_ledger.py` quản lý để phục hồi cấu hình lịch sử `reconstruct_pit_config_at_msc` khi kiểm toán Parity & tính Epoch hiệu suất), `datasets/*_signals.parquet` và `recommendations.json`.
5. **`data/research/` & `data/agent_bus/` (R&D Evidence Ledger & Multi-Agent Observability Store):**
   - `data/research/research_journal.jsonl` + `reports/research_journal.md` (SSOT nhật ký R&D chụp `config_snapshot` + `config_hash`, đối chiếu `research_journal.py drift`).
   - `data/agent_bus/` (`digest_latest.json`, `flow_cards/`, `history/`, `locks.json`, `manifests_index.json`, `tasks.json`, `events.jsonl`) do `tools/agent_bus.py` biên dịch nguyên tử phục vụ đọc phân tầng L0/L1/L2 và khóa `PARITY_LOCKED`.

---

## 6. CONTROL, OBSERVABILITY & RESEARCH PLANE (`AGENT BUS, HARNESS & LOCAL MCP`)

Toàn bộ lớp công cụ AI Ops & Định lượng vận hành tách biệt hoàn toàn ở mặt phẳng kiểm soát/nghiên cứu (`tools/`, `scripts/research_journal.py`, `.agents/`), tuân thủ nguyên tắc **`100% Zero Hot-Path Interference`** (không can thiệp, không import vào luồng khớp lệnh runtime `app/`):

- **Lõi SSOT, X-Ray & Safe-Patch ([`tools/radartrading_ops/`](../tools/radartrading_ops/__init__.py)):** Hợp nhất cấu hình 3 tầng (`Code Default -> JSON Seed -> SQLite Override`) của toàn bộ 34 luồng, quét vị thế mở trên 35 file SQLite (`Live` + `34 Paper DB`) ở chế độ chỉ đọc an toàn (`?mode=ro`), chụp X-Quang nến đa khung nhân quả (`0 look-ahead`), chấm cổng tốt nghiệp `PAPER ⇄ LIVE` và cập nhật cấu hình đồng bộ 2 tầng có khóa `Open-Position Lock` + `PARITY_LOCKED Gate` + `Anti-Overfit Gate`.
- **Agent Bus Đa Tầng & Định Tuyến Task ([`tools/agent_bus.py`](../tools/agent_bus.py)):** Gom toàn bộ trạng thái 34 luồng + `BOSS` thành 3 tầng tiết kiệm ngữ cảnh (`L0 digest`, `L1 card`, `L2 detail`), tự động gắn khóa `PARITY_LOCKED` khi có `LOGIC_PARITY_ALERT`, đánh giá Boss AI Scorecard theo `initial_risk` thực, quản lý chỉ mục `manifests_index` theo `config_hash`, tổng hợp `rollup` 30 ngày và định tuyến hàng đợi task R&D có kiểm chứng bằng chứng `research_journal`.
- **Nhật ký R&D & Kiểm tra Config Drift ([`scripts/research_journal.py`](../scripts/research_journal.py)):** Lưu trữ bắt buộc mọi kết luận R&D (`ADOPTED`, `REJECTED`, `INCONCLUSIVE`, `IN_PROGRESS`, `MONITOR`), tự chụp `config_snapshot` hiệu lực và phát hiện cấu hình lệch (`MATCH / DRIFTED / NO_SNAPSHOT / NO_ENTRY`).
- **Stdio MCP Server Không Phụ Thuộc Ngoài ([`tools/radartrading_mcp.py`](../tools/radartrading_mcp.py) & `.agents/plugins/radartrading-ops/`):** Cung cấp **15 MCP tools** chuẩn JSON-RPC 2.0 (`radartrading_get_roster_ssot`, `radartrading_check_open_positions`, `radartrading_evaluate_graduation_gates`, `radartrading_inspect_trade_xray`, `radartrading_apply_verified_update`, `radartrading_run_parity_drift_audit`, `radartrading_compare_manifests`, `radartrading_run_backtest`, `radartrading_bus_digest`, `radartrading_bus_flow_cards`, `radartrading_bus_detail`, `radartrading_bus_tasks`, `radartrading_boss_audit`, `radartrading_boss_pit_payload`, `radartrading_boss_replay`) kèm chế độ `--cli` song hành.
- **Governance Lifecycle Hooks ([`tools/agent_hooks.py`](../tools/agent_hooks.py) & [`.agents/hooks.json`](../.agents/hooks.json)):** Chốt chặn vật lý hóa `AGENTS.md` dưới `< 150ms` (chặn comment/docstring mới trong code Python, khóa lệnh ghi cấu hình SQLite trực tiếp khi có vị thế `OPEN`, nhắc đồng bộ `1:1` với `scripts/backtest_live_parity.py` khi sửa logic chiến lược lõi, và nhắc ghi `scripts/research_journal.py add` sau mọi phiên backtest/thử nghiệm).
- **Live ↔ Backtest Parity Drift Harness ([`tools/parity_drift_audit.py`](../tools/parity_drift_audit.py)):** Đối chiếu tự động từng lệnh đóng/mở trên 35 file SQLite với manifest `scripts/backtest_live_parity.py` (kết hợp sổ cái PIT `app/config_ledger.py`), phân loại thành 5 nhóm (`MATCHED_CLEAN`, `EXECUTION_COST_DRIFT`, `LIFECYCLE_DRIFT`, `BT_ONLY_DATA_OR_GATE`, `LOGIC_PARITY_ALERT`).
- **Multi-Agent Quant Tournament Harness ([`tools/quant_tournament_harness.py`](../tools/quant_tournament_harness.py)):** Điều phối nghiên cứu tối ưu hóa đa luồng qua 3 pha `scout` (chấm điểm ưu tiên & phân nhóm theo 9 họ POI không giẫm chân), `run-grid` (điều tiết `1..5` tiến trình song song theo RAM vật lý Windows `GlobalMemoryStatusEx`, giữ tối thiểu `2.5 GB` headroom, hỗ trợ chia sẻ `MmapBundle`) và `referee` (trọng tài định lượng 5 cổng tích hợp `Plateau Gate` `>= 3` điểm lân cận liên tiếp để tự động loại bỏ `REJECTED_SPIKE`).

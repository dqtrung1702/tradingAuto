# RadarTrading — Hệ Thống Giao Dịch Tự Động Đa Luồng SMC Hybrid (MT5 Live & Paper)

> Hệ thống giao dịch tự động đa khung thời gian theo trường phái **Smart Money Concepts (SMC) & Vi cấu trúc Thanh khoản** trên nền tảng **MetaTrader 5 (Exness Cent / Standard)**, tích hợp công cụ kiểm định **1:1 True Live-Parity (Tick + Lifecycle)**.
>
> **Kiến trúc Cá Thể Độc Lập Ngang Hàng — Mỗi Luồng Tự Chọn Chế Độ `Live MT5` hoặc `Paper Độc Lập` (`34` luồng thuộc `7` mã, cô lập DB riêng):**
> - **Nhóm `XAUUSDc` (`11` luồng độc lập ngang hàng `X1..X11`):** **`X1`** Strong Institutional OB (`5m/1h/4h`, `l1_ob_only=True`, `l1_align_setup=True`, Âu–Mỹ `06–20 UTC`, `SL [10..22] / TP [15..34]`, `max_chase=2.0`), **`X2`** Liquidity Acceptance Breakout (`5m/15m/1h`, Âu–Mỹ), **`X3`** Broken Liquidity S/R Flip Retest (`15m/1h/4h`, Âu–Mỹ), **`X4`** OB Breaker (`5m/1h/4h`, Âu–Mỹ), **`X5`** Key Liquidity SFP (`15m/1h/4h`), **`X6`** Liquidity SFP Scalp (`3m/9m/45m`, SL/TP nới rộng chống quét râu phụ), **`X7`** EMA21 Pullback (`15m/1h/4h`, Âu–Mỹ), **`X8`** Range Breakout-20 (`15m/1h/4h`, Âu–Mỹ, `swing_left=3`), **`X9`** ICT Unicorn `Breaker ∩ FVG` (`5m/1h/4h`, Âu–Mỹ, `RR=1.8`), **`X10`** 2022 ICT Model `9m Sweep → 3m FVG` (`3m/9m/45m`, `9m == 45m`, Âu–Mỹ, `RR=1.8`), **`X11`** ICT Silver Bullet `Killzone Raid → 5m Disp FVG` (`5m/1h/4h`, `03:00–04:30 & 09:30–11:00 NY`, `RR=1.6`).
> - **Nhóm `BTCUSDc` (`12` luồng độc lập ngang hàng `B1..B12`):** `B1` Institutional OB+FVG Aligned (`5m/1h/4h`, `SL [420..1000]`, khiên `EMA21_4H 0.25x ATR`), `B2` EMA21 Pullback (`15m/1h/4h`, `max_mss_body=1.60`, khiên `EMA21_4H 0.25x ATR`, cản `OB >= 0.87R`), `B3` OB Breaker (`5m/15m/1h`, khiên `EMA21_1H 0.25x ATR`), `B4` V-Reversal Breakout (`15m/1h ngược 4h`, `max_ov_e21=0.55`), `B5` Swing-Sweep RSI Div (`15m/1h/4h`), **`B6`** Liquidity Acceptance Breakout (`15m/1h/4h`, khiên `EMA21_1H <= 2.0x ATR` & khóa mỏ SL `12h`), **`B7`** Broken Liquidity S/R Flip Retest (`5m/15m/1h`, khiên cản `OB 1H/4H >= 0.90R`), **`B8`** Liquidity SFP Scalp (`3m/9m/1h · 24/7`), **`B9`** Range Breakout (`15m/1h/4h`), **`B10`** Range Mean Reversion (`15m/1h/4h`, phiên Á & cuối tuần, `D1 Guard`, cản `OB >= 1.0R`), **`B11`** ICT Unicorn `Breaker ∩ FVG` (`3m/9m/1h · 24/7`, `RR=1.6`), **`B12`** ICT OTE `0.62–0.79 ∩ POI Confluence` (`5m/15m/1h · 24/7`, `15m == 1h`, `RR=1.6`).
> - **Nhóm Forex (`GBPUSDc, EURUSDc, USDJPYc` — `7` luồng):** `GBPUSDc` (`G1` Strong OB `15m/1h/4h` + `G2` Liquidity Breakout `15m/1h/2h` với `HTF 4h` Âu–Mỹ + `G4` OB Breaker `15m/1h/4h` Âu–Mỹ), `EURUSDc` (`E1` Key Liquidity SFP Aligned `1h == 4h` + `HTF 1d` & `ADX_1h <= 22.5` trên `30m/1h/4h` Âu–Mỹ + `E2` Liquidity Breakout & `E3` S/R Flip `15m/1h/4h` Âu–Mỹ), `USDJPYc` (`J1` Range Mean-Reversion trên `30m/1h/4h` 24h, tắt Slot 1 & 2, `SL [14..28p], TP [20..45p], RR=1.4`).
> - **Nhóm Chỉ số Mỹ & Năng lượng (`USTECc, USOILc` — `4` luồng Scalp chuyên biệt):** `USTECc` (`T1` Swing-Sweep RSI Div `5m/15m/1h`, khóa phiên Âu tiền-Mỹ `06:00–13:00 UTC`), `USOILc` (`O1` V-Reversal Breakout `5m/15m/1h` khóa phiên NYMEX Mỹ `13:00–20:00 UTC` + `O2` Liquidity Breakout `5m/15m/1h` Âu–Mỹ + `O3` OB Breaker `5m/15m/1h` khóa phiên NYMEX `12:00–20:00 UTC`).

---

## 📚 BỘ TÀI LIỆU HỆ THỐNG (`docs/` & `prompts/`)

| Tài liệu | Nội dung chính |
| :--- | :--- |
| 🤖 **[AI_KNOWLEDGE_TRANSFER.md](docs/AI_KNOWLEDGE_TRANSFER.md)** | **Cẩm nang Bàn giao Toàn diện cho AI:** Mô hình tư duy, bảng tổng hợp đủ 34 luồng ngang hàng / 7 mã (`ExperimentalFlowManager` thống nhất + luồng độc lập `BOSS`, SL/TP động theo `Rolling ATR_15m`), toán học chiến lược, vòng đời 4 nấc, 8 "bẫy chết người" cấm lặp lại và công thức 10 điểm chạm khi mở rộng dự án. |
| 🎯 **[BA.md](docs/BA.md)** | Phân tích nghiệp vụ, phân lớp tài sản, quy tắc quản trị vốn (`2% risk/lệnh`, trần `1` lệnh mở mỗi luồng, bảo vệ vòng đời + cảnh báo Telegram theo luồng, độc lập 100% với lệnh `Manual`, ngắt mạch ngày `-3.0R/luồng` cho `XAU/BTC/USTEC/USOIL`). |
| 🏗️ **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Kiến trúc FastAPI + SQLite + Parquet Tick/OHLCV + `app/vector_core` (`MmapBundle` zero-copy) + MT5, `EffectiveConfigSnapshot` 3 tầng (`SQLite -> JSON Seed -> Code Default`), sổ cái cấu hình PIT (`app/config_ledger.py`), `ExperimentalFlowManager` điều phối thống nhất 34 luồng, `BossFlowManager` (`app/boss_flow.py`) và Control/Research Plane (`tools/agent_bus.py`, `scripts/research_journal.py`, `tools/radartrading_mcp.py` 15 MCP tools). |
| 🧠 **[SMC_CONCEPT.md](docs/SMC_CONCEPT.md)** | Nguyên lý `3-Zone Institutional POI Stack`, `Key Liquidity Sweep`, `MarketContext` 7 yếu tố, neo `50% CE` vùng dày, định giá `Tiered Clear-Path DOL TP` và các mô hình `ICT Unicorn (Breaker ∩ FVG) / 2022 ICT Model / ICT Silver Bullet (X11) / ICT OTE + POI Confluence (B12) / Breaker / S/R Flip / Liquidity Breakout / EMA21 / Swing-Sweep RSI Div / Range Mean Reversion`. |
| ⚡ **[OPTIMIZATION.md](docs/OPTIMIZATION.md)** | Hằng số `Builder v33`, cơ chế co giãn SL/TP động theo `Rolling Median ATR_15m` 25 ngày + sàn `% giá`, định giá mục tiêu thanh khoản phân tầng `Tiered Clear-Path DOL TP + Independent R:R Gate`, `Anti-Hunt Forensics`, `Quant Tournament Harness`, quy luật SL/TP cho khung nhỏ (`1m/3m/5m/9m`) và 7 cổng kiểm định thống kê trên cả 34 luồng (`14d / 28d`). |
| 🛠️ **[OPERATION.md](docs/OPERATION.md)** | Sổ tay vận hành hàng ngày, Auto-Rebuild Map Plan `1H` in-process, Tailscale Serve HTTPS, 2 Scheduled Automations định kỳ (`04:00` hàng ngày & mùng `01` hàng tháng) và lệnh Backtest True Live-Parity. |
| 🗺️ **[WEEKLY_SMC_ROADMAP.md](docs/WEEKLY_SMC_ROADMAP.md)** | Lộ trình R&D chiến lược SMC/ICT hàng tuần (`X9, X10, X11, B11, B12`), nhật ký kiểm chứng các giả thuyết đã áp dụng / bác bỏ và backlog tiếp theo. |

---

## 🚀 TÍNH NĂNG CỐT LÕI HIỆN HÀNH

1. **Quản trị SL/TP & Vòng đời Lệnh Thực Chiến (`1:1 Live-Parity`):**
   - **Dynamic Rolling `ATR_15m` SL/TP Regime Scaling + `50% CE` Anchor:** Sàn/trần SL–TP (cả chuẩn lẫn override khung nhỏ `[12..25]` cho `XAU X6 3min` hay `[420..1000]` cho `BTC B1`) tự động co giãn theo tỷ lệ `Rolling Median ATR_15m` 25 ngày (`2,400` nến `15m`, vùng đệm `±10%`) kèm sàn bảo vệ `% giá`, kết hợp trần `2.2× / 1.8× ATR_trig` và neo `50% CE` khi vùng OB/FVG dày `> 1.5× ATR_trig`.
   - **Định Giá Độc Lập `SL ⊥ TP ➔ R:R Gate` & `Tiered Clear-Path DOL TP` (`PRIMARY_RR = 1.6`, Opposing Pool `[1.3R, 2.0R]`):** Bật chế độ `tp_mode = "tiered_clear_path_dol"` (`select_tiered_clear_path_dol_target`) trên 7 luồng đã vượt kiểm chứng kép 45d/90d + Plateau 5 điểm (`X2, X7, X10, X11, B2, B4, B6`: hút TP đón đầu mỏ thanh khoản hợp lưu / `Setup FVG CE` / `1H–4H Unbroken OB` có trừ đệm `spread + slippage + 0.11×ATR`, chặn fail-closed khi sát tường `PMH/PML` hoặc `4H OB` nguyên vẹn `< 0.85R`, và khóa cổng độc lập `R:R >= 1.22R`); các luồng còn lại giữ `legacy_rr` + `adjust_tp_for_htf_barriers`.
   - **Lifecycle Bảo vệ Lợi nhuận Độc Lập Từng Luồng (mặc định `PROTECT_MANUAL_POSITIONS=false` — lệnh `Manual` độc lập 100%, không chặn và không bị bot tự can thiệp):** Dời Break-Even tại `+1.2R` (`+be_offset`), `Pre-News Shield` (`+0.35R` trước tin đỏ cho lệnh Auto), chốt lời một phần `50%` tại vùng `85% TP` + nới TP tối đa 3 nấc (`Momentum TP Extension`) hoặc khóa lãi `38%` (`Defensive Profit Lock`), phát cảnh báo Telegram thời gian thực theo từng luồng.
2. **Tự Động Hóa Map Plan `1H` Nội Tại & 2 Scheduled Automations Định Kỳ:**
   - **In-Process Auto-Rebuild Map Plan & Khiên Tin Đỏ (`XX:00:05 UTC` hàng giờ trong `app/main.py`):** Tự động cập nhật Key Liquidity 7 mã & Lịch ForexFactory ngay sau khi đóng nến `1H` (`< 5s`), bảo toàn các sự kiện đặc thù trong `data/today_events.json`.
   - **Daily Ops — Kiểm toán Parity `Backtest ↔ Live` 24h, Tinh chỉnh Tham số 14/28 Ngày & Cổng `Paper ⇄ Live` (`04:00 GMT+7` hàng ngày):** [`prompts/daily_ops_and_tuning.md`](prompts/daily_ops_and_tuning.md) → `scripts/tuning_run.py` + `tools/parity_drift_audit.py` + `scripts/daily_flow_promotion_audit.py` + `tools/agent_bus.py`.
   - **Kiểm toán Chiến lược Hàng tháng (`09:00 ngày 01`):** [`prompts/monthly_strategy_audit.md`](prompts/monthly_strategy_audit.md) → `scripts/monthly_strategy_audit.py` + `tools/agent_bus.py rollup` (+ xử lý/cập nhật Backtest-first khi cần).
3. **Quản trị Bằng Chứng R&D, Sổ Cái Cấu Hình PIT & Agent Bus Đa Tầng (`Zero Hot-Path Interference`):**
   - **Sổ cái cấu hình Point-In-Time (`app/config_ledger.py`):** Tự động lưu vết mọi thay đổi tham số, khung thời gian và chế độ thực thi để tái dựng cấu hình lịch sử (`reconstruct_pit_config_at_msc`) khi kiểm toán Parity và đồng bộ Epoch hiệu suất.
   - **Nhật ký R&D bắt buộc (`scripts/research_journal.py`):** Chụp `config_snapshot` + `config_hash` cho mọi phiên kiểm định và tự động phát hiện lệch cấu hình (`drift`).
   - **Agent Bus & Local MCP (`tools/agent_bus.py`, `tools/radartrading_mcp.py`):** Gom ngữ cảnh L0/L1/L2 (`digest`, `card`, `detail`), khóa tự động `PARITY_LOCKED` khi phát hiện `LOGIC_PARITY_ALERT`, định tuyến task R&D và cung cấp 15 MCP tools không phụ thuộc ngoài.
4. **AI Đánh Giá Đóng Vị Thế Mở (`app/position_close_review.py` + `prompts/AI_Position_Close_Review.md`):**
   - Đánh giá độc lập các vị thế đang mở theo cấu trúc đa khung nhân quả (`CLOSE_NOW` vs `HOLD_POSITION`, lưu vết `data/boss_close_reviews.jsonl`), phân biệt *Wick Probe / Double-Sweep* với *Body Close Invalidation* và *Exposed SL Magnet*, kích hoạt từ nút `🤖 AI Đánh giá đóng` trên Web UI hoặc bộ API `/api/positions/evaluate-close*`, `/api/flows/{id}/positions/{pid}/evaluate-close`, `/api/boss/close-reviews*`.
5. **Chuẩn An Toàn Vận Hành & Kế Toán Đa Tiền Tệ (Sau Wave 3):**
   - Cả 34 luồng đều có `initial_balance = 40.0` USD; SQLite chuẩn hóa cột `paper_account.currency` và `closed_trades.pnl_currency`; `LiveMT5` chặn **stale-quote fail-closed**; cả Live lẫn Paper đều thực thi ngắt mạch ngày `FLOW_DAILY_STOP_R = -3.0R` riêng từng luồng trên nhóm biến động cao (`XAU/BTC/USTEC/USOIL`). Kiểm chứng bằng `1,067` unit tests PASS (`68` file test).

---

## ⚡ KHỞI ĐỘNG & KIỂM ĐỊNH NHANH

```powershell
# 1. Khởi chạy RadarTrading Core (Web Dashboard tại http://127.0.0.1:8000)
.\Launch_RadarTrading_Core.bat
# Hoặc chạy trực tiếp bằng uvicorn:
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 2. Chạy Backtest True Live-Parity (khớp 1:1 Tick bid/ask + toàn bộ Lifecycle Live; mặc định chạy đủ 34 luồng SSOT)
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc,GBPUSDc,EURUSDc,USDJPYc,USTECc,USOILc --full --compare-db

# 3. Xem tổng quan sức khỏe 34 luồng (Agent Bus L0 Digest) & Kiểm tra lệch cấu hình R&D
.venv\Scripts\python.exe tools/agent_bus.py build --quiet
.venv\Scripts\python.exe tools/agent_bus.py digest
.venv\Scripts\python.exe scripts/research_journal.py drift
```
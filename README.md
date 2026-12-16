# RadarTrading — Hệ Thống Giao Dịch Tự Động Đa Luồng SMC Hybrid (MT5 Live & Paper)

> Hệ thống giao dịch tự động đa khung thời gian theo trường phái **Smart Money Concepts (SMC) & Vi cấu trúc Thanh khoản** trên nền tảng **MetaTrader 5 (Exness Cent / Standard)**, tích hợp công cụ kiểm định **1:1 True Live-Parity (Tick + Lifecycle)**.
>
> **Kiến trúc Cá Thể Độc Lập Ngang Hàng — Mỗi Luồng Tự Chọn Chế Độ `Live MT5` hoặc `Paper Độc Lập` (`24` luồng thuộc `7` mã, cô lập DB riêng):**
> - **Nhóm `XAUUSDc` (`8` luồng độc lập ngang hàng `X1..X8`):** **`X1`** Strong Institutional OB (`5m/1h/4h`, `l1_ob_only=True`, Âu–Mỹ `06–20 UTC`, `SL [10..22] / TP [15..34]`, `max_chase=2.5`), **`X2`** Liquidity Acceptance Breakout (`5m/15m/1h`, Âu–Mỹ), **`X3`** Broken Liquidity S/R Flip Retest (`15m/1h/4h`, Âu–Mỹ), **`X4`** OB Breaker (`5m/1h/4h`, Âu–Mỹ), **`X5`** Key Liquidity SFP (`15m/1h/4h`), **`X6`** Liquidity SFP Scalp (`3m/9m/45m`, SL/TP nới rộng chống quét râu phụ), **`X7`** EMA21 Pullback (`15m/1h/4h`), **`X8`** Range Breakout-20 (`15m/1h/4h`, `swing_left=3`).
> - **Nhóm `BTCUSDc` (`7` luồng độc lập ngang hàng `B1..B7`):** `B1` Institutional OB+FVG Aligned (`5m/1h/4h`, `SL [420..1000]`, khiên `EMA21_4H 0.25x ATR`), `B2` EMA21 Pullback (`15m/1h/4h`, `max_mss_body=1.60`, khiên `EMA21_4H 0.25x ATR`), `B3` OB Breaker (`9m/20m/4h`, khiên `EMA21_4H 0.25x ATR`), `B4` V-Reversal Breakout (`15m/1h ngược 4h`, `max_ov_e21=0.55`), `B5` Swing-Sweep RSI Div (`15m/1h/4h`), **`B6`** Liquidity Acceptance Breakout (`15m/1h/4h`, khiên `EMA21_1H <= 2.0x ATR` & khóa mỏ SL `12h`), **`B7`** Broken Liquidity S/R Flip Retest (`5m/15m/1h`, khiên cản `OB 1H/4H >= 0.90R`).
> - **Nhóm Forex (`GBPUSDc, EURUSDc, USDJPYc` — `6` luồng):** `GBPUSDc` (`G1` Strong OB `15m/1h/4h` + `G2` Liquidity Breakout `15m/1h/4h` Âu–Mỹ), `EURUSDc` (`E1` Key Liquidity SFP `30m/1h/4h` Âu–Mỹ + `E2` Liquidity Breakout & `E3` S/R Flip `15m/1h/4h` Âu–Mỹ), `USDJPYc` (`J1` Strong OB Aligned trên `30m/1h/4h` Âu–Mỹ, `SL [14..28p], TP [20..45p], RR=1.5`).
> - **Nhóm Chỉ số Mỹ & Năng lượng (`USTECc, USOILc` — `3` luồng Scalp chuyên biệt):** `USTECc` (`T1` Swing-Sweep RSI Div `5m/15m/1h`, khóa phiên Âu tiền-Mỹ `06:00–13:00 UTC`), `USOILc` (`O1` V-Reversal Breakout `5m/15m/1h` khóa phiên NYMEX Mỹ `13:00–20:00 UTC` + `O2` Liquidity Breakout `5m/15m/1h` Âu–Mỹ).

---

## 📚 BỘ TÀI LIỆU HỆ THỐNG (`docs/` & `prompts/`)

| Tài liệu | Nội dung chính |
| :--- | :--- |
| 🤖 **[AI_KNOWLEDGE_TRANSFER.md](docs/AI_KNOWLEDGE_TRANSFER.md)** | **Cẩm nang Bàn giao Toàn diện cho AI:** Mô hình tư duy, bảng tổng hợp 24 luồng / 7 mã (`6` luồng lõi + `18` luồng chuyên biệt, SL/TP động theo `Rolling ATR_15m`), toán học chiến lược, vòng đời 4 nấc, 8 "bẫy chết người" cấm lặp lại và công thức 10 điểm chạm khi mở rộng dự án. |
| 🎯 **[BA.md](docs/BA.md)** | Phân tích nghiệp vụ, phân lớp tài sản, quy tắc quản trị vốn (`2% risk/lệnh`, trần `1` lệnh mở mỗi luồng, bảo vệ vòng đời + cảnh báo Telegram cho cả vị thế Auto & `Manual`, Cooldown `4h` BTC cùng chiều sau SL, ngắt mạch ngày `-3.0R/luồng`). |
| 🏗️ **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Kiến trúc FastAPI + SQLite + Parquet Tick/OHLCV + MT5, `SMCAutoManager` (`6` luồng lõi: `X1, X5, B1, G1, E1, J1`), `ExperimentalFlowManager` (`18` luồng chuyên biệt: `X2..X4, X6..X8, B2..B7, G2, E2, E3, T1, O1, O2`) và cơ chế hot-reload. |
| 🧠 **[SMC_CONCEPT.md](docs/SMC_CONCEPT.md)** | Nguyên lý `3-Zone Institutional POI Stack`, `Key Liquidity Sweep`, neo `50% CE` vùng dày và các mô hình `Breaker / S/R Flip / Liquidity Breakout / EMA21 / Swing-Sweep RSI Div`. |
| ⚡ **[OPTIMIZATION.md](docs/OPTIMIZATION.md)** | Hằng số `Builder v28`, cơ chế co giãn SL/TP động theo `Rolling Median ATR_15m` 25 ngày + sàn `% giá`, quy luật SL/TP cho khung nhỏ (`1m/3m/5m/9m`) và 7 cổng kiểm định thống kê trên cả 24 luồng (`14d / 28d`). |
| 🛠️ **[OPERATION.md](docs/OPERATION.md)** | Sổ tay vận hành hàng ngày, Auto-Rebuild Map Plan `1H` in-process, 2 Scheduled Automations định kỳ (`04:00` hàng ngày & mùng `01` hàng tháng) và lệnh Backtest True Live-Parity. |

---

## 🚀 TÍNH NĂNG CỐT LÕI HIỆN HÀNH

1. **Quản trị SL/TP & Vòng đời Lệnh Thực Chiến (`1:1 Live-Parity`):**
   - **Dynamic Rolling `ATR_15m` SL/TP Regime Scaling + `50% CE` Anchor:** Sàn/trần SL–TP (cả chuẩn lẫn override khung nhỏ `[12..25]` cho `XAU X6 3min` hay `[420..1000]` cho `BTC B1`) tự động co giãn theo tỷ lệ `Rolling Median ATR_15m` 25 ngày (`2,400` nến `15m`, vùng đệm `±10%`) kèm sàn bảo vệ `% giá`, kết hợp trần `2.2× / 1.8× ATR_trig` và neo `50% CE` khi vùng OB/FVG dày `> 1.5× ATR_trig`.
   - **Mục tiêu Chốt lời Thực dụng (`PRIMARY_RR = 1.6`, Opposing Pool `[1.3R, 2.0R]`):** Tự động kéo TP đón đầu cản cứng HTF (`adjust_tp_for_htf_barriers`) trên toàn bộ các luồng.
   - **Lifecycle Bảo vệ Lợi nhuận Độc Lập Từng Luồng (mặc định `PROTECT_MANUAL_POSITIONS=false` — lệnh `Manual` độc lập 100%, không chặn và không bị bot tự can thiệp):** Dời Break-Even tại `+1.2R` (`+be_offset`), `Pre-News Shield` (`+0.35R` trước tin đỏ cho lệnh Auto), chốt lời một phần `50%` tại vùng `85% TP` + nới TP tối đa 3 nấc (`Momentum TP Extension`) hoặc khóa lãi `38%` (`Defensive Profit Lock`), phát cảnh báo Telegram thời gian thực theo từng luồng.
2. **Tự Động Hóa Map Plan `1H` Nội Tại & 2 Scheduled Automations Định Kỳ:**
   - **In-Process Auto-Rebuild Map Plan & Khiên Tin Đỏ (`XX:00:05 UTC` hàng giờ trong `app/main.py`):** Tự động cập nhật Key Liquidity 7 mã & Lịch ForexFactory ngay sau khi đóng nến `1H` (`< 5s`), bảo toàn các sự kiện đặc thù trong `data/today_events.json`.
   - **Tin Đỏ `today_events.json` (`48–72h`), Kiểm toán Parity `Backtest ↔ Live` 24h & Tinh chỉnh Tham số 14/28 Ngày (`04:00 GMT+7` hàng ngày):** [`prompts/smc_param_tuning_prompt.md`](prompts/smc_param_tuning_prompt.md) → `scripts/tuning_run.py` + `scripts/build_daily_liquidity_map.py` + `tools/parity_drift_audit.py`.
   - **Kiểm toán Chiến lược Hàng tháng (`09:00 ngày 01`):** [`prompts/monthly_strategy_audit_prompt.md`](prompts/monthly_strategy_audit_prompt.md) → `scripts/monthly_strategy_audit.py`.

---

## ⚡ KHỞI ĐỘNG & KIỂM ĐỊNH NHANH

```powershell
# 1. Khởi chạy RadarTrading Core (Web Dashboard tại http://127.0.0.1:8000)
.\Launch_RadarTrading_Core.bat
# Hoặc chạy trực tiếp bằng uvicorn:
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 2. Chạy Backtest True Live-Parity (khớp 1:1 Tick bid/ask + toàn bộ Lifecycle Live)
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc,GBPUSDc,EURUSDc,USDJPYc,USTECc,USOILc --flows X1,X2,X3,X4,X5,X6,X7,X8,B1,B2,B3,B4,B5,B6,B7,J1,G1,G2,E1,E2,E3,T1,O1,O2 --full --compare-db
```
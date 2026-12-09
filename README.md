# RadarTrading — Hệ Thống Giao Dịch Tự Động Đa Luồng SMC Hybrid (MT5 Live & Paper)

> Hệ thống giao dịch tự động đa khung thời gian theo trường phái **Smart Money Concepts (SMC) & Vi cấu trúc Thanh khoản** trên nền tảng **MetaTrader 5 (Exness Cent / Standard)**, tích hợp công cụ kiểm định **1:1 True Live-Parity (Tick + Lifecycle)**.
>
> **Kiến trúc Cá Thể Độc Lập Ngang Hàng — Mỗi Luồng Tự Chọn Chế Độ `Live MT5` hoặc `Paper Độc Lập` (`21` luồng thuộc `7` mã, `l1/l2/l8..l10/x2,x3/b3,b4,b6..b9/t1/u1` cô lập DB riêng):**
> - **Nhóm `XAUUSDc` (`7` luồng độc lập ngang hàng):** **`X1`** Composite Institutional POI (`9m/45m/3h`, hợp nhất `Strong OB + OB Breaker + Aligned IFVG + Aligned Displacement FVG` để tối ưu cỡ mẫu Tuning, Âu–Mỹ `06–20 UTC`), `L2` Key Liquidity SFP (`15m/1h/4h`), `L8` Liquidity SFP Scalp (`3m/9m/45m`, SL/TP nới rộng chống quét râu phụ), `L9` EMA21 Pullback (`15m/1h/4h`), `L10` Range Breakout-20 (`15m/1h/4h`), **`X2`** Liquidity Acceptance Breakout (`5m/15m/1h`, Âu–Mỹ, Paper), **`X3`** Broken Liquidity S/R Flip Retest (`15m/1h/4h`, Âu–Mỹ, Paper). *(Đã gộp `L1, L4, L5, L7` thành `X1`)*.
> - **Nhóm `BTCUSDc` (`8` luồng độc lập ngang hàng):** `B1` Institutional OB+FVG Aligned (`5m/1h/4h`, `SL [420..1000]`), `B2` Key Liquidity SFP Aligned (`5m/15m/4h`, `SL [320..800]`), `B3` EMA21 Pullback (`15m/1h/4h`), `B4` OB Breaker (`9m/20m/4h`), `B6` V-Reversal Breakout (`15m/1h ngược 4h`, Paper), `B7` Swing-Sweep RSI Div (`15m/1h/4h`), **`B8`** Liquidity Acceptance Breakout (`15m/1h/4h`, Paper), **`B9`** Broken Liquidity S/R Flip Retest (`5m/15m/1h`, Paper). *(Đã bỏ `B5` do trùng 82% tín hiệu với `B1`)*.
> - **Nhóm Forex (`GBPUSDc, EURUSDc, USDJPYc`):** `GBPUSDc` (`L1, L2` trên `15m/1h/4h`), `EURUSDc` (`L2` trên `15m/1h/4h`), `USDJPYc` (`Chỉ J1` Strong OB Aligned trên `5m/15m/1h`, `SL [14..28p], TP [20..45p], RR=1.5`, Live, đã bỏ `L2`).
> - **Nhóm Chỉ số Mỹ & Năng lượng (`USTECc, USOILc` — Scalp chuyên biệt, Live):** `USTECc` (`T1` Swing-Sweep RSI Div `5m/15m/1h`, khóa phiên Âu tiền-Mỹ `06:00–13:00 UTC`), `USOILc` (`U1` V-Reversal Breakout `5m/15m/1h`, khóa phiên NYMEX Mỹ `13:00–20:00 UTC`).

---

## 📚 BỘ TÀI LIỆU HỆ THỐNG (`docs/` & `prompts/`)

| Tài liệu | Nội dung chính |
| :--- | :--- |
| 🤖 **[AI_KNOWLEDGE_TRANSFER.md](docs/AI_KNOWLEDGE_TRANSFER.md)** | **Cẩm nang Bàn giao Toàn diện cho AI:** Mô hình tư duy, bảng tổng hợp 17 luồng / 7 mã (`XAU X1` Composite POI + SL/TP động theo `Rolling ATR_15m`), toán học chiến lược, vòng đời 4 nấc, 8 "bẫy chết người" cấm lặp lại và công thức 10 điểm chạm khi mở rộng dự án. |
| 🎯 **[BA.md](docs/BA.md)** | Phân tích nghiệp vụ, phân lớp tài sản, quy tắc quản trị vốn (`2% risk/lệnh`, trần `1` lệnh mở mỗi luồng (luồng độc lập, không trần tổng), lỗ ngày `8%` và Circuit Breaker `2 SL -> 120p` *(hai cổng này đang tạm bypass)*). |
| 🏗️ **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Kiến trúc FastAPI + SQLite + Parquet Tick/OHLCV + MT5, `SMCAutoManager` (`X1/L1/B1/J1`, `L2/B2`), `ExperimentalFlowManager` (XAU `L8..L10`, BTC `B3, B4, B6, B7`, `USTEC T1`, `USOIL U1`) và cơ chế hot-reload. |
| 🧠 **[SMC_CONCEPT.md](docs/SMC_CONCEPT.md)** | Nguyên lý `3-Zone Institutional POI Stack` (`X1 Composite POI`), `Key Liquidity Sweep`, neo `50% CE` vùng dày và các mô hình `Breaker / IFVG / EMA21 / Breakout`. |
| ⚡ **[OPTIMIZATION.md](docs/OPTIMIZATION.md)** | Hằng số `Builder v20`, cơ chế co giãn SL/TP động theo `Rolling Median ATR_15m` 25 ngày + sàn `% giá`, quy luật SL/TP cho khung nhỏ (`1m/3m/5m`) và 7 cổng kiểm định thống kê trên cả 17 luồng (`14d / 28d`). |
| 🛠️ **[OPERATION.md](docs/OPERATION.md)** | Sổ tay vận hành hàng ngày, 3 Scheduled Automations (`04:00`, `06:30/13:30/18:30`, mùng `01` hàng tháng) và lệnh Backtest True Live-Parity. |

---

## 🚀 TÍNH NĂNG CỐT LÕI HIỆN HÀNH

1. **Quản trị SL/TP & Vòng đời Lệnh Thực Chiến (`1:1 Live-Parity`):**
   - **Dynamic Rolling `ATR_15m` SL/TP Regime Scaling + `50% CE` Anchor:** Sàn/trần SL–TP (cả chuẩn lẫn override khung nhỏ `[12..25]` cho `L8 3min` hay `[420..1000]` cho `BTC B1`) tự động co giãn theo tỷ lệ `Rolling Median ATR_15m` 25 ngày (`2,400` nến `15m`, vùng đệm `±10%`) kèm sàn bảo vệ `% giá`, kết hợp trần `2.2× / 1.8× ATR_trig` và neo `50% CE` khi vùng OB/FVG dày `> 1.5× ATR_trig`.
   - **Mục tiêu Chốt lời Thực dụng (`PRIMARY_RR = 1.6`, Opposing Pool `[1.3R, 2.0R]`):** Tự động kéo TP đón đầu cản cứng HTF (`adjust_tp_for_htf_barriers`) trên toàn bộ các luồng.
   - **Lifecycle Bảo vệ Lợi nhuận:** Dời Break-Even tại `+1.2R` (`+be_offset`), `Pre-News Shield` (`+0.35R` trước tin đỏ), chốt lời một phần `50%` tại vùng `85% TP` + nới TP tối đa 3 nấc (`Momentum TP Extension`) hoặc khóa lãi `38%` (`Defensive Profit Lock`).
2. **3 Scheduled Automations Tự Động Hóa:**
   - **Bản đồ Key Liquidity & Khiên Tin Đỏ (`06:30, 13:30, 18:30 GMT+7`):** [`prompts/daily_liquidity_map_prompt.md`](prompts/daily_liquidity_map_prompt.md) → `scripts/build_daily_liquidity_map.py`.
   - **Tinh chỉnh Tham số 14 Ngày (`04:00 GMT+7`):** [`prompts/smc_param_tuning_prompt.md`](prompts/smc_param_tuning_prompt.md) → `scripts/tuning_run.py`.
   - **Kiểm toán Chiến lược Hàng tháng (`09:00 ngày 01`):** [`prompts/monthly_strategy_audit_prompt.md`](prompts/monthly_strategy_audit_prompt.md) → `scripts/monthly_strategy_audit.py`.

---

## ⚡ KHỞI ĐỘNG & KIỂM ĐỊNH NHANH

```powershell
# 1. Khởi chạy RadarTrading Core (Web Dashboard tại http://127.0.0.1:8000)
.\Launch_RadarTrading_Core.bat
# Hoặc chạy trực tiếp bằng uvicorn:
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 2. Chạy Backtest True Live-Parity (khớp 1:1 Tick bid/ask + toàn bộ Lifecycle Live)
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc,USDJPYc,USTECc,USOILc --flows X1,X2,X3,L2,L8,L9,L10,B1,B2,B3,B4,B6,B7,B8,B9,J1,T1,U1 --full --compare-db
```

---

## 🧪 QUY TẮC CHẠY KIỂM THỬ (`AGENTS.md`)

Tuân thủ nghiêm ngặt [AGENTS.md](AGENTS.md) — **chỉ chạy duy nhất file unit test đích danh** cho module vừa sửa (tuyệt đối không chạy `unittest discover`):

```powershell
.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py
.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py
.venv\Scripts\python.exe -m unittest tests/test_symbol_isolation.py
.venv\Scripts\python.exe -m unittest tests/test_live_trading.py
.venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py
```

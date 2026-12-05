# RadarTrading — Hệ Thống Giao Dịch Tự Động Đa Luồng SMC Hybrid (MT5 Live & Paper)

> Hệ thống giao dịch tự động đa khung thời gian theo trường phái **Smart Money Concepts (SMC) & Vi cấu trúc Thanh khoản** trên nền tảng **MetaTrader 5 (Exness Cent / Standard)**, tích hợp công cụ kiểm định **1:1 True Live-Parity (Tick + Lifecycle)**.
>
> **Kiến trúc Cá Thể Độc Lập — Chỉ Gom Nhóm Theo Mã Giao Dịch (`TRADING_MODE=live`, không có luồng chính hay luồng phụ):**
> - **Nhóm `XAUUSDc` (`8` luồng độc lập ngang hàng):** `L1` Strong OB (`9m/45m/3h`), `L2` Key Liquidity SFP (`15m/1h/4h`), `L4` OB Breaker (`9m/45m/3h`), `L5` IFVG Aligned (`9m/45m/3h`), `L7` Displacement FVG (`9m/45m/3h`), `L8` Liquidity SFP Scalp (`3m/9m/45m`, SL/TP nới rộng chống quét râu phụ), `L9` EMA21 Pullback (`15m/1h/4h`), `L10` Range Breakout-20 (`15m/1h/4h`).
> - **Nhóm `BTCUSDc` (`5` luồng độc lập ngang hàng):** `B1` Institutional OB+FVG Aligned (`5m/1h/4h`, `SL [420..1000]`), `B2` Key Liquidity SFP Aligned (`5m/15m/4h`, `SL [320..800]`), `B3` EMA21 Pullback (`15m/1h/4h`), `B4` OB Breaker (`9m/20m/4h`), `B5` Displacement FVG Aligned (`5m/1h/4h`).
> - **Nhóm Forex (`GBPUSDc, EURUSDc, USDJPYc`):** `GBPUSDc` (`L1, L2` trên `15m/1h/4h`), `EURUSDc` (`L2` trên `15m/1h/4h`), `USDJPYc` (`L2` trên `5m/15m/1h`).

---

## 📚 BỘ TÀI LIỆU HỆ THỐNG (`docs/` & `prompts/`)

| Tài liệu | Nội dung chính |
| :--- | :--- |
| 🎯 **[BA.md](docs/BA.md)** | Phân tích nghiệp vụ, phân lớp tài sản, quy tắc quản trị vốn (`2% risk/lệnh`, trần `1` lệnh mở mỗi luồng (luồng độc lập, không trần tổng), lỗ ngày `8%` và Circuit Breaker `2 SL -> 120p` *(hai cổng này đang tạm bypass)*). |
| 🏗️ **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Kiến trúc FastAPI + SQLite + Parquet Tick/OHLCV + MT5, `SMCAutoManager`, `ExperimentalFlowManager` (XAU `L4..L10` & BTC `B3..B5`) và cơ chế hot-reload. |
| 🧠 **[SMC_CONCEPT.md](docs/SMC_CONCEPT.md)** | Nguyên lý `3-Zone Institutional POI Stack`, `Key Liquidity Sweep`, neo `50% CE` vùng dày và các mô hình `Breaker / IFVG / EMA21 / Breakout`. |
| ⚡ **[OPTIMIZATION.md](docs/OPTIMIZATION.md)** | Hằng số `Builder v18`, bảng trần SL/TP động theo ATR, quy luật SL/TP cho khung thời gian nhỏ (`1m/3m/5m`) và 7 cổng kiểm định thống kê. |
| 🛠️ **[OPERATION.md](docs/OPERATION.md)** | Sổ tay vận hành hàng ngày, 3 Scheduled Automations (`04:00`, `06:30/13:30/18:30`, mùng `01` hàng tháng) và lệnh Backtest True Live-Parity. |

---

## 🚀 TÍNH NĂNG CỐT LÕI HIỆN HÀNH

1. **Quản trị SL/TP & Vòng đời Lệnh Thực Chiến (`1:1 Live-Parity`):**
   - **Dynamic ATR SL Ceiling & `50% CE` Anchor:** Trần SL động (`2.2× ATR_trig` cho L1/POI, `1.8× ATR_trig` cho L2; cấu hình riêng `[12..25]` điểm cho `L8 3min`) kết hợp neo SL qua điểm cân bằng `50% CE` khi vùng OB/FVG dày `> 1.5× ATR_trig`.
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
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc --flows L1,L2,L4,L5,L7,L8,L9,L10,B1,B2,B3,B4,B5 --full --compare-db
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

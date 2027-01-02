# BÁO CÁO TỔNG KẾT NĂM 2026 — THỰC NGHIỆM R&D & BACKTEST TRUE LIVE-PARITY 34 LUỒNG

- **Thời điểm lập báo cáo:** `2027-01-02`
- **Phạm vi dữ liệu:** `2026-01-01 00:00:00 UTC` (`07:00 VN`) → `2026-12-31 23:59:59 UTC` (đã lọc loại đúng `1` lệnh ngày `01/01/2027` của `B11`).
- **Phạm vi hệ thống:** Đủ **34/34 luồng** trên **7 mã tài sản** (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `GBPUSDc`, `USDJPYc`, `USOILc`, `USTECc`), sử dụng cấu hình hiệu lực runtime hiện hành (`effective_config`).
- **Động cơ kiểm định:** `scripts/backtest_live_parity.py` (Tick + Lifecycle 1:1, không look-ahead, Exness Cent Zero-Commission, Swap-Free) & `scripts/portfolio_replay.py`.
- **Dữ liệu nguồn tổng hợp:** [annual_2026_summary.json](file:///c:/tradingAuto/scratch/annual_2026_summary.json) từ 6 manifest bất biến trong `scratch/bt_2026_manifests/`.

---

## 1. Tóm tắt Điều hành (Executive Summary)

| Chỉ số | Toàn bộ 34 luồng (Độc lập) | Tập `TICK-EXACT` (83.2%) | Tập `OHLC-FALLBACK` (16.8%) | Nửa đầu năm H1 (01–06) | Nửa cuối năm H2 (07–12) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Số lệnh (`n`)** | **2,869** | 2,387 | 482 | 1,458 | 1,411 |
| **Cơ cấu (TP/TR/BE/SL/OP)** | 245 / 1,136 / 102 / 1,385 / 1 | 167 / 956 / 94 / 1,169 / 1 | 78 / 180 / 8 / 216 / 0 | 104 / 535 / 53 / 766 / 0 | 141 / 601 / 49 / 619 / 1 |
| **Winrate (`WR%`)** | **51.4%** | 50.7% | 55.0% | 47.2% | 55.8% |
| **Profit Factor (`PF`)** | **1.25** | 1.21 | 1.52 | 1.05 | 1.50 |
| **Expectancy (`R/lệnh`)** | **+0.128R** | +0.105R | +0.238R | +0.028R | +0.231R |
| **Tổng Net R** | **+366.18R** | **+251.30R** | +114.88R | +40.13R | +326.06R |
| **Max Drawdown (R)** | **66.99R** | 66.16R | 15.50R | 66.99R | 25.93R |

### So sánh 4 kịch bản Portfolio Replay (Vốn khởi điểm `4,000.00`, rủi ro `2%/lệnh` lãi kép, ngắt mạch ngày `-3R/luồng`)

| Kịch bản danh mục | Số luồng | Ứng viên → Chấp nhận | Bị loại (`flow_daily_stop`) | Net R chấp nhận | Final Equity | Return % | Realized MaxDD % | Peak Open (Risk%) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. ALL 34 Flows** | 34 | 2,869 → 2,867 | 2 | **+366.55R** | 1,636,413.61 | +40,810.34% | **79.89%** | 11 (22.0%) |
| **2. LIVE ONLY (Hiện hành)** | 14 | 1,198 → 1,196 | 2 | **+116.26R** | 24,533.42 | +513.34% | **77.85%** | 5 (10.0%) |
| **3. PAPER ONLY (Hiện hành)** | 20 | 1,671 → 1,671 | 0 | **+250.29R** | 312,674.89 | +7,716.87% | **46.69%** | 10 (20.0%) |
| **4. CORE WF (`BOTH_POS` & `PF≥1.15`)** | **18** | 1,648 → 1,647 | 1 | **+311.37R** | 963,885.67 | +23,997.14% | **36.38%** | 8 (16.0%) |

> **Kết luận chiến lược quan trọng nhất:**
> 1. **30/34 luồng có lãi**, nhưng cấu trúc phân bổ `LIVE` hiện tại (`11/14` luồng LIVE nằm trên `XAUUSDc`) đang bị **lệch rủi ro nghiêm trọng**: nhóm `LIVE` chỉ tạo ra `+116.26R` nhưng chịu `MaxDD = 77.85%` (vì XAU lỗ `-36.88R` trong H1), trong khi nhóm `PAPER` tạo tới `+250.29R` (gấp `2.15×`) với `MaxDD = 46.69%`.
> 2. Nếu chỉ chạy tập **18 luồng lõi đạt Walk-Forward `BOTH_POS` & `PF ≥ 1.15`** (`B2, B3, B4, B6, B7, B8, B9, B11, B12, E1, E2, E3, G4, O1, O3, T1, X8, X11`), hệ thống giữ lại tới **85.0% tổng lợi nhuận (`+311.37R`)** đồng thời **giảm hơn một nửa Realized MaxDD từ `79.89%` xuống còn `36.38%`**.

---

## 2. Phân tích theo Tài sản (7 Symbols) & Trung thực Nguồn giá

| Symbol | Số luồng (Live) | `n` | `WR%` | `PF` | Net R | MaxDD (R) | `Tick%` | H1 Net R (`PF`) | H2 Net R (`PF`) | Ghi chú chất lượng dữ liệu |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **BTCUSDc** | 12 (3) | 1,310 | 52.4% | **1.32** | **+205.19R** | 25.84R | **97.3%** | +79.01R (1.23) | +126.17R (1.42) | 35.70M ticks; 89 gaps>120s (max 7.65h). Rất đáng tin cậy. |
| **XAUUSDc** | 11 (11) | 943 | 50.4% | 1.17 | **+84.83R** | **68.93R** | 85.8% | **-36.88R (0.86)** | +121.71R (1.55) | 33.38M ticks; 263 gaps>120s (max 3.56h). **Cảnh báo OHLC bias!** |
| **USOILc** | 3 (0) | 196 | 51.0% | **1.34** | **+32.86R** | 11.27R | 18.9% | +4.39R (1.08) | +28.46R (1.65) | Tick từ `2026-09-20` (6.94M ticks); 81.1% là OHLC fallback. |
| **USTECc** | 1 (0) | 125 | 52.8% | **1.37** | **+22.12R** | 9.22R | 31.2% | +2.34R (1.07) | +19.78R (1.80) | Tick từ `2026-09-20` (11.15M ticks); Tick PF=1.74 (+12.41R). |
| **EURUSDc** | 3 (0) | 139 | 50.7% | **1.30** | **+20.92R** | 12.43R | 82.7% | +9.44R (1.24) | +11.49R (1.37) | 10.71M ticks; 200 gaps>120s. Tick tốt hơn OHLC. |
| **GBPUSDc** | 3 (0) | 104 | 51.0% | 1.02 | +1.08R | 13.51R | 73.1% | -6.16R (0.79) | +7.24R (1.28) | 13.95M ticks; 252 gaps>120s. `G2` (-5.69R) kéo tụt. |
| **USDJPYc** | 1 (0) | 52 | 48.1% | 0.97 | **-0.81R** | 14.44R | 69.2% | -12.02R (0.50) | +11.20R (2.94) | 12.71M ticks; 243 gaps>120s. `TICK` âm `-4.45R`. |

### Cảnh báo Kiểm toán Parity (`TICK-EXACT` vs `OHLC-FALLBACK` — AGENTS.md Mục 2.4)
- **Độ lệch nghiêm trọng trên `XAUUSDc`:** Trong `+84.83R` tổng của 11 luồng Vàng, có tới **`+71.30R` (84.1%, `PF=2.56`, `WR=62.7%`) đến từ 134 lệnh `OHLC-FALLBACK` (14.2%)**, trong khi `809 lệnh TICK-EXACT (85.8%)` chỉ đạt `+13.53R` (`PF=1.03`, `WR=44.4%`). Nguyên nhân: khi dữ liệu tick có lỗ hổng >120s, engine rơi về mô phỏng nến 1m OHLC vốn không phản ánh hết quét râu/trượt spread thực tế nội giây của XAU. Do đó **4 luồng XAU đang LIVE thực chất ÂM trên `TICK-EXACT`**: `X3` (`-8.92R`), `X10` (`-5.65R`), `X7` (`-4.78R`), `X4` (`-2.72R`).
- **Hiệu ứng ngược trên `EURUSDc` / `GBPUSDc`:** Mô hình OHLC fallback cộng spread+slippage khá chặt khiến tập `OHLC-FALLBACK` âm `-14.37R`, trong khi tập `TICK-EXACT` (78.6% lệnh) lại đạt **`+36.64R` (`PF=1.40`)**.
- **Độ tin cậy cao nhất thuộc về `BTCUSDc`:** `97.3%` là `TICK-EXACT` (`1,275/1,310 lệnh`), đạt **`+184.55R` (`PF=1.30`)** thuần trên tick thực.

---

## 3. Phân tích theo Chu kỳ (Tháng / Quý), Phiên & Chiều giao dịch

### Hiệu suất theo Quý & Tháng năm 2026

| Kỳ | `n` | `WR%` | `PF` | Net R | MaxDD (R) | Kỳ | `n` | `WR%` | `PF` | Net R | MaxDD (R) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| **Q1** | 699 | 46.6% | 1.07 | +25.32R | 40.10R | **2026-01** | 211 | 51.2% | 1.31 | +32.07R | 11.54R |
| **Q2** | 759 | 47.7% | 1.04 | +14.81R | 40.44R | **2026-02** | 229 | 49.3% | 1.19 | +22.10R | 13.58R |
| **Q3** | 678 | 50.7% | 1.18 | +64.67R | 25.93R | **2026-03** | 259 | 40.5% | **0.82** | **-28.85R** | **40.10R** |
| **Q4** | 733 | **60.5%** | **1.87** | **+261.38R** | 25.15R | **2026-04** | 260 | 44.2% | **0.90** | **-15.19R** | 30.55R |
| | | | | | | **2026-05** | 269 | 45.4% | **0.92** | **-11.91R** | 27.27R |
| | | | | | | **2026-06** | 230 | 54.4% | 1.39 | +41.90R | 19.92R |
| | | | | | | **2026-07** | 240 | 47.5% | 1.02 | +2.17R | 25.93R |
| | | | | | | **2026-08** | 196 | 53.6% | 1.31 | +29.06R | 13.20R |
| | | | | | | **2026-09** | 242 | 51.6% | 1.27 | +33.45R | 9.28R |
| | | | | | | **2026-10** | 252 | 59.1% | 1.77 | +81.15R | 7.47R |
| | | | | | | **2026-11** | 249 | **66.7%** | **2.43** | **+120.63R** | 7.18R |
| | | | | | | **2026-12** | 232 | 55.4% | 1.54 | +59.61R | 25.15R |

- **9/12 tháng có lãi**, chỉ lỗ liên tiếp 3 tháng mùa xuân (**Tháng 3–5/2026**: tổng `-55.95R`, trùng pha biến động nhiễu mạnh của XAU). **Q4/2026** bùng nổ (`+261.38R`, chiếm `71.4%` tổng lợi nhuận năm).

### Hiệu suất theo Phiên & Chiều lệnh

| Phân nhóm | `n` | `WR%` | `PF` | Net R | Nhận định |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **London (`07–13 UTC`)** | 1,023 | **54.0%** | **1.40** | **+193.67R** | Phiên hiệu quả nhất (chiếm 52.9% tổng lợi nhuận) |
| **Asia (`00–07 UTC`)** | 603 | 53.2% | 1.33 | +97.06R | Ổn định cao (chủ yếu BTC + các luồng Á) |
| **New York (`13–21 UTC`)** | 1,243 | 48.5% | **1.11** | +75.44R | Tần suất cao nhất nhưng PF thấp nhất (nhiễu tin & quét thanh khoản Mỹ) |
| **Chiều `SELL`** | 1,595 | 52.9% | **1.33** | **+253.39R** | Vượt trội cả tần suất lẫn chất lượng |
| **Chiều `BUY`** | 1,274 | 49.6% | 1.17 | +112.80R | Dương ổn định, không lệch cực đoan |

---

## 4. Phân tích theo Nhóm Chiến lược (`poi_kind`)

| Chiến lược (`poi_kind`) | Luồng | `n` | `WR%` | `PF` | Net R | MaxDD (R) | Đánh giá |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `unicorn` | B11, X9 | 352 | 52.8% | 1.40 | **+66.50R** | 9.08R | Chủ lực số 1, hiệu quả cao cả BTC & XAU |
| `breaker_ob` | B3, G4, O3, X4 | 243 | 51.9% | **1.44** | **+51.51R** | 11.71R | Rất ổn định đa tài sản (trừ X4 yếu trên tick) |
| `range_breakout` | B9, X8 | 171 | **57.9%** | **1.52** | **+38.80R** | **6.14R** | Tỷ số Net/DD (`6.32`) xuất sắc |
| `liq_flip_retest` | B7, E3, X3 | 272 | 50.9% | 1.25 | +34.55R | 16.62R | Rất mạnh trên BTC (`B7`) & EUR (`E3`), yếu trên XAU (`X3`) |
| `liq_breakout` | B6, E2, G2, O2, X2 | 256 | 50.0% | 1.20 | +26.98R | 24.93R | Phân hóa: mạnh ở `B6, X2, O2, E2`; lỗ nặng ở `G2` |
| `v_reversal_breakout` | B4, O1 | 145 | 52.4% | 1.34 | +24.16R | 12.47R | Ổn định (`BOTH_POS` cả 2 luồng) |
| `ema_pullback` | B2, X7 | 469 | 48.6% | 1.09 | +23.39R | 26.54R | Tần suất cao nhất; `B2` tốt nhưng `X7` bào mòn trên tick |
| `sfp_sweep` | B8, X6 | 163 | 54.0% | 1.29 | +22.79R | 6.94R | Scalping 3m/9m gọn, DD thấp |
| `swing_sweep_div` | B5, T1 | 238 | 49.6% | 1.13 | +16.14R | 20.47R | Trái cực: `T1` (+22.12R) vs `B5` (-5.99R) |
| `silver_bullet` | X11 | 49 | **59.2%** | **1.75** | +15.37R | **4.12R** | Ngôi sao XAU (Tick PF=1.74) |
| `key_liquidity_sfp` | E1, X5 | 116 | 51.7% | 1.25 | +15.03R | 18.56R | `E1` rất sắc (PF=1.83); `X5` DD lớn & SL Drift 5.72R |
| `ote_confluence` | B12 | 25 | **72.0%** | **2.91** | +13.96R | **2.11R** | Hiệu suất/rủi ro cao nhất hệ thống (mẫu vừa) |
| `smc_poi_stack` | B1, G1, X1 | 146 | 51.4% | 1.18 | +13.53R | 15.62R | Trung bình khá, cần lọc H1 |
| `ict_2022` | X10 | 150 | 46.7% | 1.04 | +3.71R | 14.46R | Yếu trên tick (`-5.65R`), cần tối ưu lại |
| `range_mean_reversion` | B10, J1 | 74 | 48.6% | **0.99** | **-0.24R** | 16.53R | **Yếu nhất hệ thống**, không phù hợp thị trường có trend 2026 |

---

## 5. Bảng Xếp Hạng Chi Tiết Toàn Bộ 34 Luồng (Sắp xếp theo Net R)

*(Ghi chú cột: `Mode`: `L`=Live, `P`=Paper; `WF`: Walk-Forward H1/H2; `Tk NetR / Tk PF`: kết quả riêng trên tập `TICK-EXACT`; `OH NetR`: kết quả trên `OHLC-FALLBACK`; `SL Drift`: tổng R trượt lỗ vượt quá `-1.0R`)*

| # | Flow | Sym | Mode | Chiến lược (`TF`) | `n` | `WR%` | `PF` | **Net R** | MaxDD | H1 R | H2 R | WF | `Tick%` | **Tk NetR** | **Tk PF** | OH NetR | SL Drift |
| :-: | :--- | :--- | :-: | :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :--- | :-: | :-: | :-: | :-: | :-: |
| 1 | **B11** | BTC | P | `unicorn` (3m/9m/1h) | 267 | 54.7% | 1.44 | **+54.50** | 12.13 | +43.56 | +10.94 | `BOTH_POS` | 98.1% | **+48.86** | **1.40** | +5.65 | 4.36R |
| 2 | **B3** | BTC | P | `breaker_ob` (5m/15m/1h) | 115 | 54.8% | 1.63 | **+33.05** | 7.54 | +19.20 | +13.85 | `BOTH_POS` | 98.3% | **+30.53** | **1.58** | +2.52 | 1.51R |
| 3 | **B7** | BTC | P | `liq_flip_retest` (5m/15m/1h) | 145 | 52.4% | 1.33 | **+24.04** | 11.29 | +6.87 | +17.18 | `BOTH_POS` | 97.2% | **+24.23** | **1.34** | -0.18 | 3.46R |
| 4 | **B9** | BTC | P | `range_breakout` (15m/1h/4h) | 74 | 59.5% | 1.74 | **+23.15** | 3.75 | +8.78 | +14.37 | `BOTH_POS` | 97.3% | **+21.23** | **1.68** | +1.92 | 1.26R |
| 5 | **T1** | USTEC | P | `swing_sweep_div` (5m/15m/1h) | 125 | 52.8% | 1.37 | **+22.12** | 9.22 | +2.34 | +19.78 | `BOTH_POS` | 31.2% | **+12.41** | **1.74** | +9.71 | 0.73R |
| 6 | **B2** | BTC | P | `ema_pullback` (15m/1h/4h) | 272 | 48.9% | 1.15 | **+21.92** | 16.14 | +2.99 | +18.94 | `BOTH_POS` | 97.8% | **+20.92** | **1.15** | +1.00 | 4.56R |
| 7 | **B8** | BTC | **L** | `sfp_sweep` (3m/9m/1h) | 101 | 53.5% | 1.34 | **+16.73** | 8.83 | +13.34 | +3.39 | `BOTH_POS` | 97.0% | **+14.65** | **1.31** | +2.08 | 1.71R |
| 8 | **X8** | XAU | **L** | `range_breakout` (15m/1h/4h) | 97 | 56.7% | 1.36 | **+15.65** | 5.98 | +3.19 | +12.46 | `BOTH_POS` | 79.4% | +3.98 | 1.10 | +11.68 | 0.97R |
| 9 | **X11** | XAU | **L** | `silver_bullet` (5m/1h/4h) | 49 | 59.2% | 1.75 | **+15.37** | 4.12 | +3.37 | +11.99 | `BOTH_POS` | 89.8% | **+13.69** | **1.74** | +1.67 | 0.60R |
| 10 | **O1** | USOIL | P | `v_reversal_breakout` (5m/15m/1h) | 66 | 54.5% | 1.51 | **+15.34** | 6.49 | +0.53 | +14.81 | `BOTH_POS` | 21.2% | +1.63 | 1.23 | +13.70 | 0.23R |
| 11 | **B12** | BTC | P | `ote_confluence` (5m/15m/1h) | 25 | 72.0% | 2.91 | **+13.96** | 2.11 | +2.77 | +11.19 | `BOTH_POS` | 92.0% | **+10.69** | **2.46** | +3.27 | 0.32R |
| 12 | **X9** | XAU | **L** | `unicorn` (5m/1h/4h) | 85 | 47.1% | 1.27 | **+11.99** | 14.61 | -7.16 | +19.16 | `H1_NEG_H2_POS` | 83.5% | +7.73 | 1.19 | +4.27 | 1.13R |
| 13 | **X2** | XAU | **L** | `liq_breakout` (5m/15m/1h) | 63 | 55.6% | 1.42 | **+11.86** | 12.40 | -2.23 | +14.09 | `H1_NEG_H2_POS` | 81.0% | +2.60 | 1.10 | +9.26 | 0.56R |
| 14 | **E3** | EUR | P | `liq_flip_retest` (15m/1h/4h) | 73 | 51.4% | 1.31 | **+11.17** | 5.73 | +3.76 | +7.41 | `BOTH_POS` | 80.8% | **+16.47** | **1.65** | -5.30 | 1.38R |
| 15 | **O3** | USOIL | P | `breaker_ob` (5m/15m/1h) | 53 | 50.9% | 1.39 | **+10.14** | 2.50 | +5.78 | +4.37 | `BOTH_POS` | 15.1% | +2.22 | 1.71 | +7.92 | 0.17R |
| 16 | **X5** | XAU | **L** | `key_liquidity_sfp` (15m/1h/4h) | 101 | 50.5% | 1.18 | **+9.79** | 19.55 | -2.57 | +12.36 | `H1_NEG_H2_POS` | 92.1% | +0.71 | 1.01 | +9.08 | **5.72R** |
| 17 | **B6** | BTC | P | `liq_breakout` (15m/1h/4h) | 22 | 59.1% | 1.94 | **+8.91** | 3.14 | +3.65 | +5.26 | `BOTH_POS` | 90.9% | **+8.91** | **2.06** | -0.01 | 0.49R |
| 18 | **B4** | BTC | **L** | `v_reversal_breakout` (15m/1h/4h) | 79 | 50.6% | 1.22 | **+8.83** | 8.35 | +2.00 | +6.83 | `BOTH_POS` | 97.5% | +7.05 | 1.17 | +1.78 | 1.84R |
| 19 | **O2** | USOIL | P | `liq_breakout` (5m/15m/1h) | 77 | 48.0% | 1.18 | **+7.38** | 10.08 | -1.91 | +9.29 | `H1_NEG_H2_POS` | 19.5% | +5.04 | 1.83 | +2.34 | 0.10R |
| 20 | **X1** | XAU | **L** | `smc_poi_stack` (5m/1h/4h) | 29 | 55.2% | 1.52 | **+6.88** | 4.37 | -0.71 | +7.59 | `H1_NEG_H2_POS` | 72.4% | +3.92 | 1.39 | +2.96 | 0.21R |
| 21 | **X6** | XAU | **L** | `sfp_sweep` (3m/9m/45m) | 62 | 54.8% | 1.21 | **+6.06** | 5.68 | -4.04 | +10.10 | `H1_NEG_H2_POS` | 91.9% | +2.98 | 1.11 | +3.08 | 0.74R |
| 22 | **G4** | GBP | P | `breaker_ob` (15m/1h/4h) | 19 | 57.9% | 1.69 | **+5.62** | 4.21 | +0.81 | +4.82 | `BOTH_POS` | 73.7% | +4.28 | 1.70 | +1.34 | 0.20R |
| 23 | **B1** | BTC | **L** | `smc_poi_stack` (5m/1h/4h) | 75 | 48.0% | 1.14 | **+5.50** | 10.40 | -5.81 | +11.31 | `H1_NEG_H2_POS` | 93.3% | +2.96 | 1.08 | +2.54 | 1.33R |
| 24 | **E1** | EUR | P | `key_liquidity_sfp` (30m/1h/4h) | 15 | 60.0% | 1.83 | **+5.24** | 2.06 | +3.21 | +2.03 | `BOTH_POS` | 100.0% | +5.24 | 1.83 | 0.00 | 0.33R |
| 25 | **E2** | EUR | P | `liq_breakout` (15m/1h/4h) | 51 | 47.1% | 1.16 | **+4.52** | 9.73 | +2.46 | +2.05 | `BOTH_POS` | 80.4% | **+8.36** | **1.41** | -3.84 | 0.95R |
| 26 | **X10** | XAU | **L** | `ict_2022` (3m/9m/45m) | 150 | 46.7% | 1.04 | +3.71 | 14.46 | -2.85 | +6.56 | `H1_NEG_H2_POS` | 93.3% | **-5.65** | **0.93** | +9.36 | 2.40R |
| 27 | **X4** | XAU | **L** | `breaker_ob` (5m/1h/4h) | 56 | 44.6% | 1.08 | +2.70 | 14.85 | -12.37 | +15.06 | `H1_NEG_H2_POS` | 83.9% | **-2.72** | **0.91** | +5.42 | 0.63R |
| 28 | **X7** | XAU | **L** | `ema_pullback` (15m/1h/4h) | 197 | 48.2% | 1.01 | +1.47 | **21.05** | -12.01 | +13.48 | `H1_NEG_H2_POS` | 90.4% | **-4.78** | **0.95** | +6.25 | **6.48R** |
| 29 | **G1** | GBP | P | `smc_poi_stack` (15m/1h/4h) | 42 | 54.8% | 1.05 | +1.14 | 4.13 | +0.18 | +0.97 | `BOTH_POS` | 78.6% | +5.68 | 1.39 | -4.53 | 2.17R |
| 30 | **B10** | BTC | P | `range_mean_reversion` (15m/1h/4h) | 22 | 50.0% | 1.05 | +0.58 | 3.96 | -1.08 | +1.65 | `H1_NEG_H2_POS` | 100.0% | +0.58 | 1.05 | 0.00 | 0.36R |
| 31 | **X3** | XAU | **L** | `liq_flip_retest` (15m/1h/4h) | 54 | 46.3% | 0.98 | **-0.66** | 11.73 | +0.48 | -1.14 | `H1_POS_H2_NEG` | 55.6% | **-8.92** | **0.54** | +8.27 | 0.97R |
| 32 | **J1** | JPY | P | `range_mean_reversion` (30m/1h/4h) | 52 | 48.1% | 0.97 | **-0.81** | 14.44 | -12.02 | +11.20 | `H1_NEG_H2_POS` | 69.2% | **-4.45** | **0.80** | +3.63 | 2.91R |
| 33 | **G2** | GBP | P | `liq_breakout` (15m/1h/2h) | 43 | 44.2% | 0.78 | **-5.69** | 9.43 | -7.15 | +1.46 | `H1_NEG_H2_POS` | 67.4% | **-3.66** | **0.79** | -2.03 | 1.91R |
| 34 | **B5** | BTC | P | `swing_sweep_div` (15m/1h/4h) | 113 | 46.0% | 0.91 | **-5.99** | 19.43 | -17.26 | +11.27 | `H1_NEG_H2_POS` | 98.2% | **-6.06** | **0.90** | +0.07 | 3.00R |

---

## 6. Chẩn đoán Điểm Rò Rỉ Lợi Nhuận & Khuyến nghị R&D Năm 2027

*(Lưu ý: Toàn bộ khuyến nghị dưới đây là đề xuất định lượng để người dùng phê duyệt; chưa sửa bất kỳ cấu hình/code nào trong `app/` hay SQLite).*

### A. 4 Điểm Rò Rỉ Lợi Nhuận Lớn Nhất Năm 2026
1. **Lệch cấu trúc danh mục LIVE (`11/14` luồng là XAU):** Khi XAU bước vào pha sideway/choppy tháng 3–5/2026, đồng loạt các luồng XAU chịu drawdown đồng pha, đẩy `Realized MaxDD` của danh mục LIVE lên `77.85%`.
2. **Ảo giác OHLC trên 4 luồng XAU LIVE (`X3, X10, X7, X4`):** Tổng lỗ thuần trên `TICK-EXACT` của 4 luồng này là **`-22.07R`**, bị che lấp bởi `+29.30R` từ các lệnh rơi vào `OHLC-FALLBACK`.
3. **Trượt giá SL (`SL Drift` vượt `-1.0R`):** Tổng R mất thêm do trượt SL trên toàn hệ thống tập trung mạnh ở `X7` (`6.48R`), `X5` (`5.72R`), `B2` (`4.56R`), `B11` (`4.36R`), `B7` (`3.46R`), `B5` (`3.00R`), `J1` (`2.91R`).
4. **Nhiễu phiên New York (`13–21 UTC`):** Chiếm `43.3%` tổng số lệnh (`1,243 lệnh`) nhưng chỉ đạt `PF=1.11`, trong khi `London` đạt `PF=1.40` và `Asia` đạt `PF=1.33`.

### B. Ma trận Khuyến nghị Hành động cho Q1/2027

| Nhóm hành động | Danh sách luồng | Cơ sở định lượng (2026 Full-Year) |
| :--- | :--- | :--- |
| **1. Ứng viên Thăng hạng `PAPER → LIVE` (Ưu tiên cao)** | **`B11, B3, B9, B7, B12, B6`** (BTC)<br>**`E3, E1, E2`** (EUR), **`G4`** (GBP) | Đều `BOTH_POS` (dương cả H1 & H2), `Tick% ≥ 73%` (BTC `>90%`), `Tick PF` từ `1.34` đến `2.46`, giúp đa dạng hóa rủi ro khỏi XAU và hạ mạnh MaxDD danh mục. |
| **2. Theo dõi thêm mẫu Tick để Thăng hạng** | **`T1`** (USTEC), **`O1, O3`** (USOIL), **`B2`** (BTC) | `BOTH_POS` và mạnh về cuối năm (`T1` Tick PF=1.74/39 lệnh); riêng `USOIL/USTEC` mới có tick từ `20/09/2026` nên cần tích lũy thêm mẫu `TICK-EXACT`. |
| **3. Giữ `LIVE` (Nòng cốt)** | **`X11, B8, B4, X9, X8, X1, X6, X2`** | `X11` (`Tick PF=1.74`), `B8` (`Tick PF=1.31`), `B4` (`BOTH_POS`) là trụ cột; `X9/X8/X1/X6/X2` dương trên tick nhưng cần giám sát H1 drawdown. |
| **4. Hạ cấp `LIVE → PAPER` & Khám nghiệm Autopsy** | **`X3, X10, X7, X4`** (và cảnh báo **`X5, B1`**) | Cả 4 luồng `X3, X10, X7, X4` đều **âm trên `TICK-EXACT`** (`-8.92R` đến `-2.72R`). `X5` có `DD=19.55R`, `SL Drift=5.72R`, `Tick PF=1.01`. |
| **5. Tạm dừng / Đại tu Entry (`PAPER` âm)** | **`B5, G2, J1`** (và theo dõi **`B10`**) | Âm cả năm trên cả tổng lẫn `TICK-EXACT` (`B5 -6.06R`, `J1 -4.45R`, `G2 -3.66R`). Cần chạy `quant-entry-optimizer` hoặc ngừng cấp vốn. |

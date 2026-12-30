# KHẢO SÁT ĐỊNH LƯỢNG NỀN TẢNG & KẾ HOẠCH DEEP RESEARCH 34 LUỒNG + BOSS AI (WAVE 1 — READ-ONLY)

- **Thời điểm chốt khảo sát:** `2026-12-28T19:35Z`
- **Chế độ thực thi:** `100% Read-Only` đối với `app/`, `scripts/`, `tools/`, `tests/` và `data/*.sqlite3`.
- **Effective Config Hash (34 luồng SSOT):** `64c97c6c09de541d7a0b1ce5e4576f87574b4932c1a2905a256e8c45cd20a523` (`degraded = false`, `storage_collisions = {}`, `drift = MATCH 34/34`, `PARITY_LOCKED = 0`).

---

## 1. Kiểm kê Độ phủ & Độ mới Dữ liệu (`data/parquet_ticks` & `data/ohlcv`) — 7 Mã Giao dịch

### 1.1. Dữ liệu Tick Parquet (`data/parquet_ticks`)
Toàn bộ 7 mã đều có dữ liệu Tick tươi đến **`2026-12-28T19:29:49Z..19:29:56Z`**, chia làm **2 tầng độ phủ lịch sử**:

| Tầng Tick | Mã (`Symbol`) | Số file | Dung lượng | Mốc đầu (`min_utc`) | Mốc cuối (`max_utc`) | Độ phủ lịch | Luồng áp dụng |
| :--- | :--- | ---: | ---: | :--- | :--- | ---: | :--- |
| **Tier-1 (~1Y Full-Tick)** | `BTCUSDc` | 362 | 565.08 MB | `2026-01-01T00:00:05Z` | `2026-12-28T19:29:55Z` | `361.81d` | `B1..B12` (12) |
| **Tier-1 (~1Y Full-Tick)** | `XAUUSDc` | 308 | 476.39 MB | `2026-01-01T23:05:00Z` | `2026-12-28T19:29:55Z` | `360.85d` | `X1..X11` (11) |
| **Tier-1 (~1Y Full-Tick)** | `GBPUSDc` | 309 | 127.99 MB | `2026-01-01T22:05:30Z` | `2026-12-28T19:29:53Z` | `360.89d` | `G1, G2, G4` (3) |
| **Tier-1 (~1Y Full-Tick)** | `EURUSDc` | 309 | 97.79 MB | `2026-01-01T22:05:12Z` | `2026-12-28T19:29:49Z` | `360.89d` | `E1, E2, E3` (3) |
| **Tier-1 (~1Y Full-Tick)** | `USDJPYc` | 309 | 117.30 MB | `2026-01-01T22:11:01Z` | `2026-12-28T19:29:54Z` | `360.89d` | `J1` (1) |
| **Tier-2 (~99d Tick)** | `USTECc` | 85 | 105.93 MB | `2026-09-20T22:00:02Z` | `2026-12-28T19:29:56Z` | `98.90d` | `T1` (1) |
| **Tier-2 (~99d Tick)** | `USOILc` | 85 | 64.71 MB | `2026-09-20T22:01:00Z` | `2026-12-28T19:29:56Z` | `98.90d` | `O1, O2, O3` (3) |

### 1.2. Dữ liệu Nến OHLCV (`data/ohlcv/<tf>/<SYMBOL>`) & Cảnh báo Khung Phụ Bị Cũ (`Stale Non-Active TFs`)

| Mã (`Symbol`) | Khung `1min` | Khung Scalp (`3m / 5m / 9m`) | Khung Trung (`15m / 30m / 45m`) | Khung HTF (`1h / 2h / 4h / 1d`) | Cảnh báo Khung Không Active (Bị trễ) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `XAUUSDc` | `26-01-01` → `26-12-28 14:37Z` | `3m,9m`: `26-01-01` → `12-28 19:33Z`<br>`5m`: `25-07-18` → `12-28 19:30Z` | `15m,45m`: `25-06` → `12-28 19:30Z`<br>⚠️ `30m` dừng `26-12-18` | `1h..1d`: `25-06..08` → `12-28` | `30min` trễ 10 ngày (`12-18`); `1min` trễ ~4.9h (`14:37Z`) |
| `BTCUSDc` | `26-01-01` → `26-12-28 14:37Z` | `3m,5m,9m`: `26-01-01` → `12-28 19:33Z` | `15m`: `25-12-04` → `12-28 19:30Z`<br>⚠️ `30m` (`12-19`), `45m` (`12-25`) | `1h,4h`: `25-12-04` → `12-28`<br>`1d`: `25-10-20` → `12-28`<br>⚠️ `2h` (`12-21`) | `30min, 45min, 2h` không có luồng dùng nên dừng ở `19..25/12` |
| `GBPUSDc` | `26-01-01` → `26-12-28 14:37Z` | ⚠️ `3m,5m,9m` dừng `26-12-18 21:55Z` (`5m` từ `25-08-15`) | `15m`: `25-07-02` → `12-28 19:30Z`<br>⚠️ `30m,45m` dừng `26-12-18` | `1h,2h,4h,1d`: `25-07..08` → `12-28` | **Cấm quét `3m/5m/9m/30m/45m` trên GBP** nếu chưa backfill! |
| `EURUSDc` | `26-01-01` → `26-12-28 14:37Z` | ⚠️ `3m,5m,9m` dừng `26-12-18 21:55Z` (`5m` từ `25-08-15`) | `15m,30m`: `25-07-02` → `12-28 19:30Z`<br>⚠️ `45m` dừng `26-12-18` | `1h,4h,1d`: `25-07..08` → `12-28`<br>⚠️ `2h` dừng `26-12-18` | **Cấm quét `3m/5m/9m/45m/2h` trên EUR** nếu chưa backfill! |
| `USDJPYc` | `26-01-01` → `26-12-28 14:37Z` | `5m`: `25-08-15` → `12-28 19:30Z`<br>⚠️ `3m,9m` dừng `26-12-18` | `15m,30m`: `25-07-02` → `12-28 19:30Z`<br>⚠️ `45m` dừng `26-12-18` | `1h,4h,1d`: `25-07..08` → `12-28`<br>⚠️ `2h` dừng `26-12-18` | **Cấm quét `3m/9m/45m/2h` trên JPY** nếu chưa backfill! |
| `USTECc` | `26-09-09` → `26-12-28 14:37Z` | `3m,9m`: `26-02-16` → `12-28 19:33Z`<br>`5m`: `25-07-17` → `12-28 19:30Z` | `15m`: `25-05-30` → `12-28 19:30Z`<br>⚠️ `30m,45m` dừng `26-12-18` | `1h,4h,1d`: `25-05..08` → `12-28`<br>⚠️ `2h` dừng `26-12-18` | Tick bắt đầu `2026-09-20`; trước `20/09` là `OHLC-Fallback` |
| `USOILc` | `26-09-08` → `26-12-28 14:37Z` | `3m,9m`: `26-02-12` → `12-28 19:33Z`<br>`5m`: `25-07-11` → `12-28 19:30Z` | `15m`: `25-05-26` → `12-28 19:30Z`<br>⚠️ `30m,45m` dừng `26-12-18` | `1h,4h,1d`: `25-05..08` → `12-28`<br>⚠️ `2h` dừng `26-12-18` | Tick bắt đầu `2026-09-20`; trước `20/09` là `OHLC-Fallback` |

### 1.3. Chuẩn hóa 3 Cửa sổ Kiểm định Chống Overfit cho Pha Deep Research
1. **Cửa sổ W1 — `45d Recent Tick-Exact` (`2026-11-13T00:00Z` → `2026-12-28T19:00Z`):** Khảo sát nhanh 34 luồng trên chế độ biến động hiện hành (`97–100% Tick-Exact`), đo `Rolling SL Drift` cuối kỳ.
2. **Cửa sổ W2 — `97d Unified Full-Tick Cross-Asset OOS` (`2026-09-21T00:00Z` → `2026-12-28T19:00Z`):** **Cửa sổ chuẩn Vàng duy nhất phủ `~98.6–100% Tick-Exact` đồng thời cả 34 luồng trên đủ 7 mã** (chứa `52 ngày Blind OOS` liền trước cửa sổ 45d, khớp trọn vẹn biên Tick `20/09` của `USTECc` & `USOILc` để chạy `portfolio_replay.py` Cổng 5 không pha tạp OHLC).
3. **Cửa sổ W3 — `Full 1Y-2026 Tick-Exact` (`2026-01-05T00:00Z` → `2026-12-28T19:00Z`, gồm `Blind OOS H1-2026: 05/01..30/06`):** Kiểm định độ bền cấu trúc dài hạn bắt buộc cho **30 luồng Tier-1 (`X1..X11, B1..B12, G1..G4, E1..E3, J1`)** với warm-up HTF đầy đủ từ cuối 2025 (bắt đầu từ `05/01` để các luồng `3m/9m` có đủ 4 ngày nến warm-up sau `01/01`). Riêng `T1, O1, O2, O3` nếu kiểm chứng thêm `1Y` phải tách riêng báo cáo `Tick-Exact (97d)` vs `OHLC-Fallback (Jan–Sep 2026)`.

---

## 2. Toàn cảnh Trạng thái Vận hành SSOT 34 Luồng (`LIVE` vs `PAPER`, Vị thế `OPEN`, Sức khỏe Đa tầng)

### 2.1. Phân bổ `LIVE` vs `PAPER` & Khóa Vị thế `OPEN`
- **`LIVE` (14 luồng):** Toàn bộ 11 luồng Vàng (`X1, X2, X3, X4, X5, X6, X7, X8, X9, X10, X11`) + 3 luồng BTC (`B1, B4, B8`). **0 vị thế `OPEN` trên MT5 / `paper_trading.sqlite3`.**
- **`PAPER` cô lập (20 luồng):** 9 luồng BTC (`B2, B3, B5, B6, B7, B9, B10, B11, B12`) + 3 GBP (`G1, G2, G4`) + 3 EUR (`E1, E2, E3`) + 1 JPY (`J1`) + 1 USTEC (`T1`) + 3 USOIL (`O1, O2, O3`).
- **Vị thế `OPEN` duy nhất toàn hệ thống (`total_open_positions = 1`):**
  - **`B2` (`data/btc_b2_paper_trading.sqlite3`)**: `position_id = e347b270-41d4-480f-9e01-795a47e20b5c`, `BTCUSDc SELL 0.13 lot`, `Entry = 48229.19`, `SL = 49004.08`, `TP = 47255.17`, `origin = auto_smc` (khớp lúc `2026-12-28T16:30Z`; *lưu ý Boss AI chấm `WAIT_SETUP` score=63 cho lệnh này vì bán đuổi trực diện vào `1H Buy OB [48043.45–48416.72]`*). Khi `B2` còn mở lệnh này, khóa `Open-Position Lock` sẽ chặn ghi đè cấu hình `B2`.

### 2.2. Bảng Tổng hợp Định lượng 34 Luồng SSOT (Cấu hình hiện hành Post-28/12)

*(Chú thích: Với 23 luồng `XAU+BTC`, cột `BT 45d` và `BT 90d/97d` lấy từ manifest chuẩn sau nâng cấp `B11 disp=0.79`, `B7 buf=0.50` và `7 luồng Tiered DOL TP` ngày 28/12; với 11 luồng `FX/Index/Oil`, lấy từ manifest `45d` & `97d Full-Tick` chuẩn hiện hành vì cấu hình chiến lược giữ nguyên `tp_mode=legacy_rr`).*

| Flow | Symbol | Mode | Họ POI & Khung (`Trig/Setup/Macro`) | `tp_mode` | BT 45d (`n / Net R / PF / WR% / DD`) | BT 90d-97d (`n / Net R / PF / WR% / DD`) | Walk-Forward `90-97d (H1 / H2)` | SL Drift (`45d` \| `90-97d`) | L1 Card 14-28d (`n / PF / Net R`) | Phân nhóm Sức khỏe |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **X1** | XAUUSDc | `LIVE` | `ob_only` (`5m/1h/4h`) | `legacy_rr` | `9 / +7.25R / 4.59 / 66.7% / 1.02R` | `10 / +8.95R / 5.43 / 70.0% / 1.02R` | `+1.70R / +7.25R` *(45d H2: `+0.61R`)* | 🔴 `CREEPING_SL` \| 🔴 `CREEPING_SL` | `0 / 0.00 / 0.00R` *(kỳ cũ 11 lệnh PF=0.12 do drift TF 20m)* | ⚠️ **Cần mổ X-Quang Tail SL Creep** |
| **X2** | XAUUSDc | `LIVE` | `liq_breakout` (`5m/15m/1h`, bias `2h`) | `tiered_dol` | `8 / +7.96R / 8.89 / 87.5% / 1.01R` | `19 / +13.38R / 4.33 / 78.9% / 1.01R` | `+5.42R / +7.96R` | `IMPROVING` \| `STABLE` | `3 / 99.0 / +3.95R` (Live 4/4 Win) | 🟢 **Trụ cột LIVE** |
| **X3** | XAUUSDc | `LIVE` | `liq_flip_retest` (`15m/1h/4h`) | `legacy_rr` | `11 / +3.46R / 1.69 / 54.5% / 1.02R` | `19 / +4.22R / 1.46 / 52.6% / 2.57R` | `-0.25R / +4.46R` *(97d: `+0.56/+4.38R`)* | `STABLE` \| `STABLE` | `7 / 2.77 / +3.54R` (Live PF=3.95) | 🟢 **Khỏe LIVE** (Overlap X7 26%) |
| **X4** | XAUUSDc | `LIVE` | `breaker_ob` (`5min/1h/4h`) | `legacy_rr` | `5 / +4.87R / 5.85 / 80.0% / 1.00R` | `10 / +6.47R / 3.14 / 70.0% / 1.01R` | `+1.61R / +4.87R` | `INSUFF` \| `STABLE` | `2 / 1.60 / +0.60R` | 🟢 **Khỏe LIVE** (Tần suất thấp) |
| **X5** | XAUUSDc | `LIVE` | `key_liquidity_sfp` (`15m/1h/4h`) | `legacy_rr` | `17 / +9.39R / 2.81 / 58.8% / 2.05R` | `29 / +15.28R / 2.46 / 58.6% / 2.05R` | `+5.90R / +9.39R` | `STABLE` \| `STABLE` | `15 / 2.01 / +5.05R` *(Phiên Mỹ `-6.55R`!)* | 🟢 **Trụ cột LIVE** *(Rò rỉ phiên Mỹ)* |
| **X6** | XAUUSDc | `LIVE` | `sfp_sweep` (`3m/9m/45m`) | `legacy_rr` | `5 / +3.78R / 4.77 / 80.0% / 1.00R` | `16 / +8.22R / 3.03 / 75.0% / 1.23R` | `+4.44R / +3.78R` | `INSUFF` \| `STABLE` | `2 / 0.00 / -2.00R` *(mẫu mới n=0)* | 🟢 **Khỏe LIVE** |
| **X7** | XAUUSDc | `LIVE` | `ema_pullback` (`15m/1h/4h`) | `tiered_dol` | `21 / +11.15R / 2.48 / 71.4% / 2.43R` | `38 / +13.93R / 1.88 / 63.2% / 3.46R` | `+2.78R / +11.15R` | `STABLE` \| `STABLE` | `14 / 1.97 / +4.86R` | 🟢 **Trụ cột LIVE** |
| **X8** | XAUUSDc | `LIVE` | `range_breakout` (`15m/1h/4h`) | `legacy_rr` | `12 / +6.39R / 3.11 / 75.0% / 1.02R` | `25 / +9.66R / 2.18 / 68.0% / 2.20R` | `+3.27R / +6.39R` | `STABLE` \| `STABLE` | `9 / 1.59 / +2.38R` (Live PF=2.52) | 🟢 **Trụ cột LIVE** |
| **X9** | XAUUSDc | `LIVE` | `unicorn` (`5m/1h/4h`) | `legacy_rr` | `10 / +9.35R / 4.11 / 70.0% / 2.00R` | `17 / +12.34R / 3.44 / 52.9% / 2.00R` | `+2.99R / +9.35R` | `STABLE` \| `STABLE` | `2 / 1.80 / +0.80R` | 🟢 **Trụ cột LIVE** |
| **X10** | XAUUSDc | `LIVE` | `ict_2022` (`3m/9m/45m`) | `tiered_dol` | `12 / +7.96R / 2.55 / 58.3% / 3.05R` | `29 / +10.95R / 1.89 / 51.7% / 3.05R` | `+2.99R / +7.96R` | `STABLE` \| `STABLE` | `2 / 1.80 / +0.80R` (+0.28R hôm nay) | 🟢 **Trụ cột LIVE** |
| **X11** | XAUUSDc | `LIVE` | `silver_bullet` (`5m/1h/4h`) | `tiered_dol` | `6 / +1.77R / 1.86 / 66.7% / 2.06R` | `13 / +7.59R / 2.86 / 69.2% / 2.06R` | `+5.82R / +1.77R` *(1Y: `n=50, +17.59R`)* | `INSUFF` \| `STABLE` | `1 / 0.00 / -1.00R` | 🟢 **Khỏe LIVE** (Sniper Killzone) |
| **B1** | BTCUSDc | `LIVE` | `smc_poi_stack` (`5m/1h/4h`) | `legacy_rr` | `13 / +4.61R / 1.85 / 53.8% / 2.05R` | `17 / +9.89R / 2.83 / 58.8% / 2.05R` | `+5.28R / +4.61R` | `STABLE` \| `STABLE` | `2 / 99.0 / +1.65R` *(Shield `-20.09R`!)* | 🟢 **Khỏe LIVE** *(Kiểm tra Shield)* |
| **B2** | BTCUSDc | `PAPER` | `ema_pullback` (`15m/1h/4h`, OB>=0.87) | `tiered_dol` | `34 / +13.64R / 1.99 / 55.9% / 4.28R` | `63 / +24.08R / 1.93 / 57.1% / 4.28R` | `+12.11R / +11.96R` | `STABLE` \| `STABLE` | `16 / 1.50 / +3.47R` *(Đang `OPEN` 1 lệnh)* | ⭐ **Ứng viên #1 `PROMOTE_TO_LIVE`** |
| **B3** | BTCUSDc | `PAPER` | `breaker_ob` (`5m/15m/1h`) | `legacy_rr` | `9 / +2.10R / 1.51 / 44.4% / 2.04R` | `24 / +1.89R / 1.14 / 41.7% / 6.08R` | `-0.20R / +2.10R` | `STABLE` \| `STABLE` | `3 / 99.0 / +4.58R` | 🟡 **Biên mỏng (PF 90d=1.14, DD=6.08R)** |
| **B4** | BTCUSDc | `LIVE` | `v_reversal_breakout` (`15m/1h/4h`) | `tiered_dol` | `11 / +0.85R / 1.16 / 45.5% / 3.08R` | `17 / +5.35R / 1.82 / 58.8% / 3.08R` | `+4.49R / +0.85R` *(45d H2: `-1.21R`)* | 🔴 `CREEPING_SL` \| 🟡 `WATCH` | `9 / 0.51 / -2.96R` (Live PF=0.03) | 🔴 **Rủi ro cao ở `LIVE` (Suy giảm H2 + SL Creep)** |
| **B5** | BTCUSDc | `PAPER` | `swing_sweep_div` (`15m/1h/4h`) | `legacy_rr` | `19 / +6.69R / 1.89 / 52.6% / 4.17R` | `32 / +12.29R / 1.96 / 53.1% / 4.17R` | `+5.60R / +6.69R` | `STABLE` \| `STABLE` | `13 / 1.13 / +0.78R` *(Âu `-3.20R`)* | ⭐ **Ứng viên `PROMOTE_TO_LIVE`** |
| **B6** | BTCUSDc | `PAPER` | `liq_breakout` (`15m/1h/4h`, cd=12h) | `tiered_dol` | `5 / +0.89R / 1.38 / 40.0% / 2.36R` | `9 / +3.98R / 2.17 / 55.6% / 2.36R` | `+3.08R / +0.89R` *(45d H2: `-2.36R`)* | `INSUFF` \| 🔴 `CREEPING_SL` | `3 / 0.80 / -0.40R` (Overlap B2 67%) | 🟡 **Giữ `PAPER` (Mẫu ít + Tail SL)** |
| **B7** | BTCUSDc | `PAPER` | `liq_flip_retest` (`5m/15m/1h`, buf=0.5) | `legacy_rr` | `23 / +10.37R / 2.25 / 65.2% / 4.08R` | `43 / +19.70R / 2.28 / 65.1% / 4.08R` | `+9.33R / +10.37R` | `STABLE` \| `STABLE` | `5 / 1.47 / +0.94R` | ⭐ **Ứng viên #2 `PROMOTE_TO_LIVE`** |
| **B8** | BTCUSDc | `LIVE` | `sfp_sweep` (`3m/9m/1h`) | `legacy_rr` | `14 / +7.64R / 2.85 / 71.4% / 2.08R` | `26 / +6.44R / 1.57 / 57.7% / 4.34R` | `-1.21R / +7.64R` | `STABLE` \| `STABLE` | `6 / 1.36 / +1.09R` *(Á `-5.26R`, Mỹ `+12.47R`)* | 🟡 **Khỏe 45d nhưng rò rỉ nặng phiên Á** |
| **B9** | BTCUSDc | `PAPER` | `range_breakout` (`15m/1h/4h`, box<=4.2) | `legacy_rr` | `11 / +10.57R / 5.90 / 81.8% / 1.08R` | `24 / +16.05R / 3.59 / 66.7% / 2.01R` | `+5.48R / +10.57R` | `STABLE` \| `STABLE` | `6 / 5.82 / +4.82R` (Overlap B2 67%) | ⭐ **Ứng viên #3 `PROMOTE_TO_LIVE`** |
| **B10** | BTCUSDc | `PAPER` | `range_mean_rev` (`15m/1h/4h`, Á+WK) | `legacy_rr` | `3 / -0.61R / 0.70 / 33.3% / 1.01R` | `7 / +1.82R / 1.60 / 57.1% / 2.01R` | `+2.43R / -0.61R` | `INSUFF` \| `INSUFF` | `3 / 0.70 / -0.60R` | 🟡 **Giữ `PAPER` (Mẫu thưa, H2 âm)** |
| **B11** | BTCUSDc | `PAPER` | `unicorn` (`3m/9m/1h`, disp=0.79) | `legacy_rr` | `33 / +2.54R / 1.14 / 45.5% / 7.11R` | `70 / +2.34R / 1.06 / 42.9% / 12.13R` | `-0.82R / +3.16R` *(90d: `-1.34R`)* | `STABLE` \| `STABLE` | `4 / 3.27 / +2.27R` (-1.11R hôm nay) | 🔴 **Cần tối ưu tiếp (MaxDD 12.13R > 6.5R, PF=1.06)** |
| **B12** | BTCUSDc | `PAPER` | `ote_confluence` (`5m/15m/1h`) | `legacy_rr` | `6 / +4.45R / 5.42 / 66.7% / 1.01R` | `10 / +9.70R / 10.64 / 70.0% / 1.01R` | `+5.25R / +4.45R` *(1Y: `n=24, +15.08R`)* | `INSUFF` \| `STABLE` | `0 / 0.00 / 0.00R` (-1.12R hôm nay) | ⭐ **Sniper PF cao (Ủ đủ 15 lệnh Paper)** |
| **G1** | GBPUSDc | `PAPER` | `ob_only` (`15m/1h/4h`) | `legacy_rr` | `5 / +0.86R / 1.43 / 40.0% / 2.02R` | `9 / +3.54R / 2.17 / 55.6% / 2.02R` | `+2.68R / +0.86R` *(45d H2: `-1.11R`)* | `INSUFF` \| 🔴 `CREEPING_SL` | `4 / 0.47 / -1.58R` (-1.11R hôm nay) | 🔴 **Cần R&D (`CREEPING_SL` 97d + ATR Drift)** |
| **G2** | GBPUSDc | `PAPER` | `liq_breakout` (`15m/1h/2h`, bias `4h`) | `legacy_rr` | `4 / -0.31R / 0.85 / 50.0% / 2.03R` | `10 / -2.13R / 0.68 / 50.0% / 2.03R` | `-2.73R / +0.59R` | `INSUFF` \| `STABLE` (SL 50%) | `4 / 0.47 / -1.60R` (Mỹ 3/3 SL) | 🔴 **Luồng Âm Duy nhất cả 45d & 97d — Ưu tiên #1** |
| **G4** | GBPUSDc | `PAPER` | `breaker_ob` (`15m/1h/4h`) | `legacy_rr` | `1 / +0.97R / 99.0 / 100% / 0.00R` | `5 / +4.34R / 5.34 / 80.0% / 0.00R` | `+1.48R / +2.86R` | `INSUFF` \| `INSUFF` | `0 / 0.00 / 0.00R` | 🟡 **Khỏe nhưng rất thưa lệnh (`n=5/97d`)** |
| **E1** | EURUSDc | `PAPER` | `key_liquidity_sfp` (`30m/1h/4h`, D1) | `legacy_rr` | `0 / 0.00R / 0.00 / 0.0% / 0.00R` | `3 / +2.19R / 3.16 / 66.7% / 0.00R` | `+2.19R / 0.00R` | `INSUFF` \| `INSUFF` | `0 / 0.00 / 0.00R` | 🟡 **Đói tín hiệu (`n=0/45d`, `n=3/97d`)** |
| **E2** | EURUSDc | `PAPER` | `liq_breakout` (`15m/1h/4h`) | `legacy_rr` | `7 / +1.57R / 1.50 / 57.1% / 1.10R` | `14 / +4.48R / 1.73 / 57.1% / 1.10R` | `+0.25R / +4.23R` | `INSUFF` \| `STABLE` | `6 / 1.40 / +1.20R` | 🟢 **Ổn định ở `PAPER` (Sắp đủ n=15)** |
| **E3** | EURUSDc | `PAPER` | `liq_flip_retest` (`15m/1h/4h`) | `legacy_rr` | `6 / +6.07R / 7.07 / 83.3% / 1.00R` | `16 / +7.92R / 2.32 / 62.5% / 2.17R` | `+1.85R / +6.07R` | `INSUFF` \| `STABLE` | `4 / 4.20 / +3.20R` | ⭐ **Ứng viên `PROMOTE_TO_LIVE` (FX tốt nhất)** |
| **J1** | USDJPYc | `PAPER` | `range_mean_rev` (`30m/1h/4h`) | `legacy_rr` | `3 / -1.19R / 0.43 / 33.3% / 1.01R` | `10 / +7.68R / 4.66 / 80.0% / 1.19R` | `+8.87R / -1.19R` | `INSUFF` \| 🔴 `CREEPING_SL` | `6 / 0.71 / -1.17R` | 🔴 **Cần R&D (`CREEPING_SL` 97d, H2 âm)** |
| **T1** | USTECc | `PAPER` | `swing_sweep_div` (`5m/15m/1h`) | `legacy_rr` | `16 / -0.10R / 0.99 / 43.8% / 4.91R` | `38 / +10.98R / 1.66 / 57.9% / 4.91R` | `+13.14R / -2.16R` *(45d H2: `-3.89R`)* | 🔴 `CREEPING_SL` \| `STABLE` | `5 / 0.34 / -2.65R` | 🔴 **Ưu tiên R&D cao (`CREEPING_SL` 45d + ATR Drift)** |
| **O1** | USOILc | `PAPER` | `v_reversal_breakout` (`5m/15m/1h`) | `legacy_rr` | `7 / -0.40R / 0.90 / 42.9% / 2.05R` | `21 / +9.95R / 2.21 / 61.9% / 2.05R` | `+8.63R / +1.31R` *(45d H2: `-0.65R`)* | `INSUFF` \| `STABLE` | `1 / 0.00 / -1.00R` (-0.19R hôm nay) | 🟡 **Suy yếu 45d (`-0.40R`, rò rỉ cuối phiên NY)** |
| **O2** | USOILc | `PAPER` | `liq_breakout` (`5m/15m/1h`, bias `4h`) | `legacy_rr` | `7 / +4.85R / 3.37 / 71.4% / 1.02R` | `17 / +5.51R / 1.78 / 58.8% / 2.03R` | `+0.78R / +4.73R` | `INSUFF` \| `STABLE` | `4 / 99.0 / +5.60R` (+0.85R hôm nay) | ⭐ **Ứng viên `PROMOTE_TO_LIVE` (Oil tốt nhất)** |
| **O3** | USOILc | `PAPER` | `breaker_ob` (`5m/15m/1h`, NYMEX) | `legacy_rr` | `4 / +0.50R / 1.25 / 50.0% / 1.02R` | `11 / +2.98R / 1.59 / 54.5% / 2.02R` | `+2.48R / +0.50R` | `INSUFF` \| `STABLE` | `1 / 0.00 / -1.00R` | 🟢 **Ổn định ở `PAPER` (Đã nâng cấp 23/12)** |

---

### 2.3. Giải mã Chính xác 4 Điểm Nóng trong Monthly Audit & Vận hành Thực tế
1. **`X1` Live 30d (`n=11, PF=0.12, Net=-517 USC, SL%=64%`):**
   - **Phân tách Epoch:** Toàn bộ 11 lệnh thua này (`prior_epoch_live_n = 11`) thuộc cấu hình SQLite bị trôi khung sang `20m/1h/3h` trước ngày `25/12` (lỗ `-5.22R` trên 1Y). Từ khi khôi phục về `5m/1h/4h` lúc `2026-12-25T02:54Z` (`rj_20261225T025432Z_0ffde9`), `X1` chưa khớp lệnh Live mới (`n=0`, 3 tín hiệu bị chặn bởi `risk_budget`).
   - **Rủi ro thực chất còn tồn tại:** Ngay trên khung chuẩn `5m/1h/4h`, backtest 45d và 90d của `X1` tuy lãi lớn (`+7.25R` PF=4.59 và `+8.95R` PF=5.43) nhưng **dính `CREEPING_SL_ALERT` ở đuôi tháng 12 (`Prior SL 0% → Tail SL 66.7%, slope +11.58%/d`, Half-2 chỉ còn `+0.61R / -0.41R`)**. Cần mổ `entry_autopsy.py` riêng cho đuôi tháng 12 của `X1`.
2. **`XAUUSDc Shield Overfilter` (`blocked=78, saved_sl=5, missed_win=73, net_r=-110.90R` trong `monthly_audit_summary.json`):**
   - **PHÁT HIỆN NHIỄU DỮ LIỆU GỐC (`TRAP_TEST` Pollution):** Trong 78 bản ghi bị chặn trên `XAUUSDc`, có tới **`71 bản ghi` là `trap_code = "TRAP_TEST"`** (dữ liệu giả từ unit test `entry=2605/stop=2600 @ 2026-11-10` lọt vào `data/tuning/live_journal.jsonl`)! Thực tế 30 ngày qua, khiên chống bẫy trên `XAUUSDc` **chỉ chặn đúng `7 lần` thật** (`4 weak_doji_vs_impulse` + `3 dead_rollover_session`).
   - **Điểm rò rỉ khiên thật sự nằm ở `BTC B1`:** Trên L1 Flow Card `B1`, phễu 14d ghi nhận `antitrap_blocked = 22, antitrap_saved_r = -20.09R`! Do đó: **Tuyệt đối không nới mù quáng khiên XAU vì con số ảo `-110.90R` của `TRAP_TEST`**; thay vào đó cần kiểm định A/B riêng ngưỡng `weak_doji_vs_impulse` trên `B1` và lọc bỏ `TRAP_TEST` khỏi trình đọc `monthly_strategy_audit.py`.
3. **Nhóm `BTCUSDc` (`PF=0.76` trong báo cáo cũ 23/12 vs Hiện trạng Post-28/12):**
   - Sau 4 đợt phẫu thuật lớn ngày `25–28/12` (đồng bộ TF 7 luồng `+108.11R/1Y`, `B2 OB Room 0.87`, `B11 disp=0.79`, `B7 buf=0.50`, `DOL TP` trên `B2/B4/B6`), tổng danh mục `BTC_12` đã đạt **`+62.13R (PF=1.84)` trên 45d** và **`+109.84R (PF=1.79)` trên 90d**.
   - **3 điểm yếu BTC còn lại cần xử lý ở Pha 2:**
     - **`B4` (`LIVE`):** Đáng ngại nhất vì đang chạy tiền thật nhưng L1 28d `PF=0.51 (-2.96R)`, BT 45d sau DOL TP chỉ đạt `+0.85R (PF=1.16)`, `H2 = -1.21R` và vẫn dính `CREEPING_SL_ALERT` trên 45d (`+6.13%/d`). Khuyến nghị xét hạ về `PAPER` hoặc siết điều kiện đảo chiều chữ V.
     - **`B11` (`PAPER`):** Sau khi nâng `disp=0.79`, PF 97d mới đạt `1.06 (+2.34R)` và `MaxDD = 12.13R` (vượt trần `6.5R`), hôm nay tiếp tục cắn SL `-1.11R`.
     - **`B8` (`LIVE`):** Tổng thể dương (`+7.64R` 45d) nhưng phân rã phiên trên L1 Card lộ rõ **phiên Á chảy máu `-5.26R` (`n=10, exp=-0.53R`)** đối lập hoàn toàn với **phiên Mỹ `+12.47R` (`n=30, exp=+0.42R`)**.
4. **Cảnh báo `REGIME_ATR_DRIFT` trên `GBPUSDc` & `USTECc`:**
   - `GBPUSDc`: `100%` lệnh bị ép vào trần/sàn SL (`F:0% / S:0% / C:100%`), trùng khớp với việc `G2` âm cả 45d (`-0.31R`) lẫn 97d (`-2.13R`) và `G1` dính `CREEPING_SL_ALERT` trên 97d.
   - `USTECc` (`T1`): Biến động 30d tăng mạnh (`Med ATR15 = 64.57, P85 = 99.54`) khiến biên cứng `risk_profiles.py` `[35.0–130.0]` (`sl_min_to_med_atr = 0.54`, `sl_max_to_p85_atr = 1.31`) quá chật, làm SL của `T1` bị ghim trần `130 pts` hoặc quá nông so với nhiễu NQ cuối năm → gây `CREEPING_SL_ALERT` (`40% → 83.3%` SL ở đuôi 45d, `H2 = -3.89R`)!

---

## 3. Khai thác Boss AI Scorecard (`+12.80R` Veto Net Saved) ➔ Cơ chế Vi cấu trúc Deterministic Mới

### 3.1. Giải phẫu 29 Ca Đối chứng Thực tế của Boss AI (30 ngày)
- **Tổng quan 30d:** `132 reviews` (`5 errors`), `3 ENTER_NOW`, `118 WAIT_SETUP`, `11 NO_SETUP`, `avg_score = 59.0`.
- **Hiệu quả Veto (`WAIT_SETUP / NO_SETUP` khi luồng con vẫn khớp lệnh): `26 ca đối chứng` ➔ Cứu đúng `18 lệnh SL`, bỏ lỡ `6 lệnh Win`, `2 lệnh BE` ➔ `Net Saved = +12.80R`!**
  - Phân bổ cứu SL theo luồng: `B2` (`3 SL / 0 Win, +3.28R`), `B11` (`2 SL / 1 Win, +0.36R`), `B1, B3, B5, B6, B7, B8, X7, G1, E3, O1, O3` (mỗi luồng cứu `1 SL / 0 Win`, ~`+1.0R`/luồng), `B4` (`1 SL / 1 BE / 1 Win nhẹ, +0.97R`), `B9` (`1 SL / 1 Win, +0.22R`); chỉ lỡ nhẹ trên `X5 (-1.05R)`, `O2 (-0.92R)`, `X10 (-0.29R)`.
- **CẢNH BÁO NGƯỢC Ở NHÁNH `ENTER_NOW` (`3 ca ngày 28/12` ➔ `0 Win / 3 SL = -3.572R`!):**
  - `B7:190838668` (`SELL`, score=`81`, parent=`-1.543R`): Bán ở vùng **Discount** (` giãn EMA21 1.76 ATR`), micro 1m chưa phá đáy.
  - `B12:e22531ae` (`SELL`, score=`77`, parent=`-1.021R`): Bán ở sâu **Discount vĩ mô (`position_pct = 0.225`)**, có `bullish_smt` với US500c và `rvol_20 = 0.85` thấp.
  - `B2:780569df` (`SELL`, score=`74`, parent=`-1.008R`): Bán ngay khi bước vào vùng cầu `M15 BPR/IFVG mua` với `rvol_20 = 0.78`.
  - *Chẩn đoán Rubric Boss AI:* Dù LLM nhận diện đúng rủi ro trong `strongest_reason_against`, thang điểm `TREND_PULLBACK` vẫn chấm `structure=24..27` + `location=13..15` + `psychology=15..16` đẩy tổng điểm vượt `65`. Cần bổ sung **chốt chặn trần điểm deterministic trong `boss_flow.py`** khi `SELL` tại Deep Macro Discount (`<= 0.25`) hoặc `BUY` tại Deep Macro Premium (`>= 0.75`) kèm `rvol_20 < 0.90`.

### 3.2. Bốn Giả thuyết Vi cấu trúc Deterministic Gợi ý từ 18 Ca `Saved SL` của Boss (CHƯA BỊ `REJECTED`)

| Mã GT | Mẫu hình Thua Lặp lại mà Boss AI Chặn Đúng | Bằng chứng Ca Thực tế (`signal_id`) | Cơ chế Vi cấu trúc / SMC (`First-Principles`) | Luồng Mục tiêu Kiểm định (Chưa bị `REJECTED`) |
| :--- | :--- | :--- | :--- | :--- |
| **H-BOSS-1** | **Mở rộng `Tiered Clear-Path DOL TP & Hard Wall Gate (<0.85R)` sang 11 luồng FX / Oil / Index** | `O3:af891fb7` (R:R về D1 FVG chỉ 1.25 → SL), `E3:0a992503` (Long đâm tường 4H EQH → SL), `G1:90a39865` (Long sát cản 1H Sell FVG → SL) | Cản thanh khoản đối diện chưa quét (`4H Unbroken OB / Major EQH-EQL / PMH-PML`) hấp thụ dòng lệnh trước mốc `+1.2R BE` (`GIVEBACK_OPPOSING_BARRIER`). Đã thắng 5/5 cổng trên 7 luồng XAU/BTC nhưng **chưa từng chạy trên 11 luồng FX/Oil/Index**. | `G1, G2, G4, E1, E2, E3, J1, T1, O1, O2, O3` (Quét Plateau 5 điểm trên `45d + 97d Full-Tick`) |
| **H-BOSS-2** | **Chốt chặn Cực trị Biên Giao dịch (`Macro Dealing-Range Extreme Chase Veto`: Cấm `BUY` ở `>85..92%` Premium / Cấm `SELL` ở `<8..15%` Discount khi chưa phá biên)** | **11/21 lệnh SL** (`B9:187926258` @ 89.3%, `B2:92b0556d` @ 86.1%, `B6:2156dc3c` @ 93.2%, `B1:188245636`, `B3:188360097`, + `B7/B12 ENTER_NOW` @ Discount 22.5%) | Theo *Auction Market Theory & ICT Dealing Range*, khớp lệnh thuận xu hướng ở `10–15%` mép cuối của biên giao dịch chưa phá vỡ (`unbroken Macro Swing High/Low`) là mua đúng vùng phân phối / bán đúng vùng hấp thụ của tổ chức. Khác hoàn toàn với `max_setup_e21_stretch_atr` (đã bị bác vì cắt sóng Parabolic sau khi đã breakout). | `B3, B4, B11, G1, G2, T1` + **Rubric Cap cho `BOSS`** |
| **H-BOSS-3** | **Khóa Thanh khoản Mỏng Cuối Phiên & Lệch Phiên Đặc thù Tài sản (`NY_LATE_DEAD_ZONE` & Session Microstructure)** | `B6:2156dc3c` (`20:30Z` SL), `O1:85e1f014` (`18:45Z` Loss); L1 Card: `X5` Mỹ `-6.55R`, `B8` Á `-5.26R`, `B4` Mỹ `-2.92R` | Sau `18:30 UTC` (đóng cửa pit NYMEX WTI) và `19:30–21:00 UTC` (`NY_LATE_DEAD_ZONE`), sổ lệnh mỏng khiến breakout/V-reversal dễ thành *False Acceptance*; với Scalp `3m` BTC (`B8`) phiên Á thiếu xung lực thanh khoản chuẩn để đẩy qua TP sau SFP. | `O1` (thu hẹp `session_end_utc` từ `20` về `[17, 18, 19]`), `B8` / `X5` (kiểm định phân tách phiên/ngưỡng điểm pool theo phiên) |
| **H-BOSS-4** | **Cooldown Mỏ Thanh khoản Vừa Từ chối & Chặn Đánh Ngược `Sweep-Reject` Tức thời (`Failed Pool / Fresh Rejection Cooldown`)** | `B9:187926258`, `B2:183744137` (vừa `sweep_reject` mạnh tại `PDH` mà vẫn vào Long → SL/BE), `X7:181915327`, `B5:181558884` | Khi giá vừa tạo râu quét và đóng thân từ chối (`Wick Sweep ≠ Body Acceptance`) tại `Major Pool (PDH/PDL/PWH/PWL)`, thanh khoản chiều đó đã bị hấp thụ. `B6` đã có `failed_pool_cooldown_hours = 12.0`, trong khi **`G2, E2, O2, X2` đang để `0.0h`**! | `G2` (đang âm `-2.13R`), `E2`, `O2` (`failed_pool_cooldown_hours` trên lưới `[3, 6, 9, 12, 18]h`) |

---

## 4. Danh mục Cấm Quét Trùng Lặp (`REJECTED` Registry 30 Ngày Qua — `research_journal.jsonl`)

Theo Quy tắc Bất biến #4 (`AGENTS.md` Mục 2.6 & Skill `quant-entry-optimizer`), **TUYỆT ĐỐI KHÔNG kiểm định lại** 9 nhóm giả thuyết đã `REJECTED` dưới đây trên cùng `config_hash` / bản chất cơ học:

| Journal ID & Ngày | Luồng (`config_hash` lúc bác) | Tham số / Giả thuyết Đã Thử nghiệm | Lý do Bị Bác bỏ (Bằng chứng Định lượng) |
| :--- | :--- | :--- | :--- |
| **`rj_20261228T102510Z_b9ed8e`**<br>`2026-12-28 10:25Z` | **23 luồng `XAU+BTC`** (`X1..X11, B1..B12` trên **hash hiện hành**) | **Group 1 Static Entry-Time SL Geometry:**<br>• `G1A1/G1A2`: Mở rộng neo SL theo True MSS Protected Swing (24 nến) & neo sâu OTE 62%.<br>• `G1B1/G1B2`: Bọc SL qua resting liquidity pool dưới SL (`score>=2.5, reach<=0.32 ATR, pad=0.08, mult<=1.22`) kèm tách/giữ BE.<br>• `G1D`: Chặn lệnh khi có inducement pool chưa quét ngay dưới SL (`score>=2.9, reach<=0.28 ATR`). | • `G1A1/A2`: Làm phình `1R`, đẩy xa TP, lỗ `-8.03R..-14.73R` (45d) & `-6.06R..-12.76R` (90d).<br>• `G1D`: Cắt nhầm 45 lệnh thắng vs 30 SL (`-30.80R` 90d, `RejExp = +0.432R`).<br>• `G1B1`: Chỉ cứu thật `2/209` lệnh SL→TP (`0.95%`), làm pha loãng R trên 23 lệnh thắng. |
| **`rj_20261228T081844Z_6f2422`**<br>`2026-12-28 08:18Z` | **16 luồng `XAU+BTC`:** `X1,X3,X4,X5,X6,X8,X9, B1,B3,B5,B7,B8,B9,B10,B11,B12` (**hash hiện hành**) | • Biến thể sửa SL (`V1: sl_strict_nonclamp`, `V1b: sl_geom_deinflate`, `V4_SL: liquidity-shielded widening`).<br>• `Tiered Clear-Path DOL TP` lưới `pt1..pt5` trên 16 luồng này. | • Mọi biến thể sửa SL có Marginal Value âm nặng (`V1 -51.74R`, `V1b -14.04R`, `V4_SL -10.58R`, `RejExp = +1.364R`).<br>• `Tiered DOL TP` trên 16 luồng này trượt cổng Plateau 5 điểm (`X3 1/5, X5 1/5, B5 2/5` hoặc không cải thiện). |
| **`rj_20261228T010105Z_5ea2fb`**<br>`2026-12-28 01:01Z` | `B1` (`03ddb7..`), `B2` (`edbed2..`), `B3` (`aec209..`), `B4` (`86b936..`), `B11` (`94d8a6..`) *(cùng lưới 4 trục trên `B5,B6,B8,B9,B10,B12`)* | **Lưới 4 trục Hệ số ATR SL/TP (288 runs):**<br>`buffer_atr_mult`, `max_sl_atr`, `max_sl_chase_atr`, `primary_rr` (`B1 max_sl_atr=5.0`, `B2 max_sl_atr=2.1/buf=0.46`, `B3 rr=1.36`, `B4 buf=0.51`, `B11 max_sl_atr=3.4`). | Dương cục bộ trên Recent 28d nhưng **sụp đổ hoàn toàn trên Prior 28d OOS**: `B2 -4.94R`, `B4 -2.24R`, `B1 -1.35R`, `B3 -0.80R`, `B11 -0.55R`. |
| **`rj_20261227T105848Z_56f9bf`**<br>`2026-12-27 10:58Z` | `B5` (`1ff3c5..`), `T1` (`8b34c4..`), `J1` (`03f3d8..`), `G4` (`4210c5..`) *(+ 408 runs 2 trục Plateau toàn bộ 34 luồng)* | • `B5 counter_htf_min_macro_stretch_atr = [1.75..2.25]`<br>• `T1 counter_htf_min_macro_stretch_atr = [0.75..1.50]`<br>• `J1 max_macro_adx = [19..31]`<br>• `G4 max_chase_atr = [2.05..2.55]` | Sụp đổ trên kiểm chứng chéo `97d Full-Tick OOS`: `B5 -1.18R`, `T1 -2.75R`, `J1 -5.69R` (`25.0` đã là điểm yên ngựa tối ưu), `G4 -0.46R` & tăng DD. |
| **`rj_20261227T012840Z_de8ead`**<br>`2026-12-27 01:28Z` | `X10` (`09484fad3298eb5b`) | Sửa lõi `find_ict_2022_zones`: `sweep_incl_last + directional_close + unmitigated_fvg`. | 60d Live-Parity giảm sâu `+7.00R → +1.05R` (PF `1.75 → 1.15`), cắt 8 Win vs 4 SL (`RejExp = +0.650R`). |
| **`rj_20261227T012833Z_ebb1be`**<br>`2026-12-27 01:28Z` | `B11` (`6ea02f..`), `X9` (`aa22d2..`) | Sửa lõi `find_unicorn_zones`: lọc FVG body-mitigated & giới hạn khoảng cách nến Breaker–FVG (`unmit_only`, `unmit_gap 24..60`). | Cả 5 biến thể đều có `RejExp > 0 (+0.164R..+0.444R)` và phá hỏng `X9` (`+14.32R → +0.83R..+4.06R`). |
| **`rj_20261226T104831Z_c3e843`**<br>`2026-12-26 10:48Z` | `X9, X10, B11` (R&D chiến lược mới XAU/BTC) | • Standalone Intermarket SMT Divergence (`XAU vs USDX/EUR/GBP`, `BTC vs USTECc`)<br>• ICT OTE `0.62–0.79` trên `XAUUSDc`<br>• ICT Silver Bullet `prior_raid` trên `BTCUSDc` | • SMT XAU `PF<=1.00, Span=0..1`; SMT BTC `-4.56R..-36.35R` (lệch pha crypto/equity).<br>• OTE XAU `-1.21R` (Vàng trend hồi nông).<br>• SB BTC `RejExp = +0.070R, 45d = -1.7R`. |
| **`rj_20261225T163341Z_9791ea`**<br>`2026-12-25 16:33Z` | `B2, B4, B5, B7` | • Thêm `max_setup_e21_stretch_atr = [1.0..2.5]` trên `B2, B4, B7`<br>• Đổi `min_opposing_htf_ob_room_r` trên `B4 (0.75..1.20)`, `B5 (0.55..1.15)`, `B7 (0.70..1.30)` | • `max_setup_e21_stretch_atr` cắt mất sóng Parabolic (`RejExp > 0`, `B4 Span=2<3`, Marginal Value âm `-1.44R..-5.71R`).<br>• Ngưỡng OB Room hiện tại của `B7 (0.90)`, `B4 (0.60)`, `B5 (None)` đã ở đỉnh bình nguyên. |
| **`rj_20261225T074815Z_6bcad1`** & **`rj_20261225T025457Z_d5fd7a`**<br>`2026-12-25` | `B4, B7, B9, B11` & `X2, X3, X4, X8, X9, X10` + `X1 e21_shield`, `X7 rr>1.40` | Lưới tham số cơ bản (`disp_mult, max_chase_atr, min_pool_score, align_setup_bias, max_box_width_atr, lookback, buffer_atr_mult, max_mss_body_atr`) trên 6 cửa sổ. | Đã nằm ngay tâm bình nguyên 4–6 điểm; các biến thể lệch khỏi tâm đều bị `Span < 3 (REJECTED_SPIKE)` hoặc `RejExp > 0` hoặc suy thoái OOS. |

---

## 5. Kế hoạch Nghiên cứu Định lượng Chi tiết cho Pha 2 (Deep Backtest Research Plan)

Để tối ưu hóa hiệu suất trên toàn bộ 34 luồng + `BOSS` mà không vi phạm 5 cổng chống overfit và không đụng các trục tham số đã `REJECTED`, Pha 2 được chia thành **5 Gói Nghiên cứu Ưu tiên (xếp theo kỳ vọng đóng góp biên & mức độ cấp bách rủi ro Live)**:

### Gói P1 — Xử lý Nhóm Luồng Âm / `CREEPING_SL_ALERT` & Lệch Chuẩn Biến động (`G2, T1, B4, G1, J1, X1`)
1. **`GBPUSDc` (`G2` âm `-2.13R/97d`, `G1` dính `CREEPING_SL` 97d) & `USTECc` (`T1` dính `CREEPING_SL` 45d `H2=-3.89R`):**
   - **Bước 1 (X-Quang):** Chạy `entry_autopsy.py` trên manifest `97d Full-Tick` cho `G2, G1, T1, J1, X1, B4`.
   - **Bước 2 (Hiệu chuẩn Biên Rủi ro Động / `risk_profiles.py` & Tham số Luồng):**
     - Kiểm định giả thuyết **`REGIME_ATR_DRIFT`** (đã được Monthly Audit cảnh báo và **chưa từng kiểm định A/B**): Trên `USTECc T1` (`sl_min=35, sl_max=130` quá chật so với `Med ATR15=64.6, P85=99.5`) và `GBPUSDc G1/G2` (`100% Clamped`), quét bình nguyên biên `sl_min_dist / sl_max_dist / tp_ceiling` chuẩn hóa theo phân vị ATR thực tế trên `45d + 97d Full-Tick`.
     - Trên **`G2`**: Kiểm định **H-BOSS-4** (`failed_pool_cooldown_hours in [4, 8, 12, 16, 24]h` — cơ chế đã chứng minh hiệu quả trên `B6` cùng họ `liq_breakout` nhưng `G2` đang để `0.0h`) + kiểm tra kiến trúc `macro_tf=2h vs 4h`.
     - Trên **`G1`**: Kiểm định `london_ny_only=True` & `align_setup_bias=True` trên `97d + 1Y Full-Tick` (hiện `G1` đang tắt cả hai khiến dính SL liên hoàn đầu phiên Âu / Á mỏng thanh khoản).
     - Trên **`J1`**: Kiểm định `require_sweep_confirm=True` & lưới `sweep_lookback_bars` (đồng bộ cơ chế xác nhận quét biên hộp đã có trên `B10` cùng họ `range_mean_reversion`).
     - Trên **`B4` (`LIVE`) & `X1` (`LIVE`):** Giải phẫu các lệnh SL nửa cuối tháng 12 (`H2`). Nếu `B4` không có biến thể vượt 5 cổng để xóa `CREEPING_SL_ALERT` 45d, đề xuất **hạ `B4` từ `LIVE` về `PAPER`** để bảo vệ vốn thật.

### Gói P2 — Mở rộng `Tiered Clear-Path DOL TP` sang 11 Luồng FX / Oil / Index (`H-BOSS-1`)
- **Phạm vi:** `G1, G2, G4, E1, E2, E3, J1, T1, O1, O2, O3` (11 luồng chưa được kiểm định ở đợt R&D ngày 28/12 vốn chỉ quét 23 luồng `XAU+BTC`).
- **Phương pháp:** Quét cùng lưới bình nguyên 5 điểm `pt_1..pt_5` (`min_effective_rr`, `max_dol_rr_cap`, `outward_extra_rr`, `dol_front_run_atr`, kèm `hard_wall_min_rr=0.85, block_on_4h_ob_wall=True`) trên **cả 2 cửa sổ `45d` và `97d Full-Tick`** (và thêm `1Y Full-Tick` cho `GBP/EUR/JPY`). Chỉ nhận các luồng đạt `Plateau >= 3/5 điểm` và vượt đủ 5 cổng trên mọi cửa sổ.

### Gói P3 — Kiểm định Vi cấu trúc Từ Boss AI: Cực trị Dealing Range & Phân tách Phiên (`H-BOSS-2` & `H-BOSS-3`)
1. **`Macro Dealing-Range Extreme Chase Gate` (`H-BOSS-2`):** Thiết kế bộ lọc nhân quả `0 look-ahead`, đối xứng `BUY ↔ SELL`, chặn lệnh vào đuổi tại cực trị biên `Macro Dealing Range` chưa phá vỡ (quét lưới ngưỡng `[0.84, 0.87, 0.90, 0.93]` cho `BUY` và `[0.16, 0.13, 0.10, 0.07]` cho `SELL`) trên các luồng có tỷ lệ `WRONG_BIAS_OR_CHASE` / `GIVEBACK` cao (`B11, B3, B4, G2, T1`).
2. **Tinh chỉnh Giờ Đóng Phiên Thanh khoản Mỏng (`H-BOSS-3`):**
   - `USOIL O1`: Quét `session_end_utc` trên `[17, 18, 19, 20]` UTC (loại bỏ vùng `NY_LATE_DEAD_ZONE` sau khi đóng pit NYMEX `18:30Z`).
   - `BTC B8` (`3m/9m/1h` SFP Scalp) & `XAU X5`: Kiểm định hiệu ứng phiên (`B8` phiên Á lỗ `-5.26R` vs Mỹ `+12.47R`; `X5` phiên Mỹ lỗ `-6.55R` vs Âu `+7.47R`) trên cửa sổ dài `97d + Full 1Y-2026` để xác nhận đây là đặc tính cấu trúc bền vững hay nhiễu mẫu nhỏ trước khi đề xuất chốt chặn phiên.

### Gói P4 — Chẩn đoán Khiên Chống Bẫy (`B1` vs `XAU`) & Mở khóa Đói Tín hiệu (`E1`, `G4`)
1. **Dọn nhiễu `TRAP_TEST` & Kiểm toán `antitrap_shield` thật:** Đối chứng A/B tắt/nới `weak_doji_vs_impulse` trên `B1` (nơi L1 Card báo `antitrap_saved_r = -20.09R`) và `X1` trên `97d + 1Y Full-Tick`.
2. **`EURUSDc E1` (`n=0/45d, n=3/97d`):** Giải phẫu nút thắt cổ chai giữa 4 khóa đồng thời (`trigger_tf=30m` + `htf_bias_tf=1d` + `allow_counter_setup=False` + `max_setup_adx=22.5`) trên `97d + 1Y Full-Tick` (chỉ dùng khung `15m/30m/1h/4h/1d` đang tươi 100%, không chạm `5m` đang trễ `18/12`).

### Gói P5 — Hiệu chuẩn Rubric Boss AI & Tổng kiểm định Danh mục (`Portfolio Overlap & Graduation`)
1. **Boss AI Discount-Short / Premium-Long Cap:** Replay trên tập 132 ca PIT (`tools/boss_review_harness.py`) chốt chặn hạ điểm `location` khi `SELL` tại `dealing_range_pct <= 0.25` hoặc `BUY` tại `>= 0.75` kèm `ltf_rvol_20 < 0.90` để chặn cụm 3 lệnh `ENTER_NOW` thua `-3.572R` ngày `28/12` mà vẫn bảo toàn `+12.80R` Veto Net Saved.
2. **Cổng 5 Portfolio Replay & Đề xuất Thăng/Hạ Hạng (`PAPER ⇄ LIVE`):**
   - Kiểm tra ma trận trùng lệnh (`co_entry_overlap`: lưu ý các cặp trùng cao hiện tại `B6↔B2 66.7%`, `B9↔B2 66.7%`, `X4↔X9 100%` trên mẫu nhỏ) và chạy `scripts/portfolio_replay.py` trên `97d Unified Full-Tick` cho toàn bộ 34 luồng.
   - Trình bảng quyết định `PROMOTE_TO_LIVE` cho nhóm 6 luồng `PAPER` xuất sắc nhất (`B2` sau khi đóng lệnh mở, `B7, B9, B5, E3, O2`) và đánh giá `KEEP_LIVE / DEMOTE_TO_PAPER` cho `B4` & `X1`.

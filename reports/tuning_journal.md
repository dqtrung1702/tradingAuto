# NHẬT KÝ KIỂM ĐỊNH & TINH CHỈNH THAM SỐ SMC (SWING INTRADAY 14 NGÀY)

## 2026-11-26 22:40 (GMT+7) — Khởi tạo chuẩn Swing Intraday (Cửa sổ 14 ngày, Key Liquidity v6)
- Độ phủ (ngày giao dịch): BTC=14.01d, XAU=9.59d, EURUSD=10.01d, USDJPY=10.00d, EURJPY=10.01d
- Baseline 14d (n | exp R | L1 exp / L2 exp): BTC=32 | +0.26R (+0.25/+0.27) | XAU=21 | +0.38R (+0.24/+0.56) | EURUSD=13 | +0.04R (-0.03/+0.12) | USDJPY=15 | +0.12R (-0.02/+0.29) | EURJPY=15 | -0.06R (+0.12/-0.22)
- Đã áp dụng: Thiết lập baseline Swing Intraday `15min / 1h / 4h` + Key Liquidity Engine v6 (`ΣR = +17.57R` trên 5 mã)
- Lý do giữ nguyên / cổng trượt chính: Toàn bộ 5 mã đang ở trạng thái cân bằng sau hiệu chỉnh khởi đầu (`0` đề xuất vượt 7 cổng).
- Chẩn đoán cấu trúc đáng chú ý (L1/L2/Gate): Lọc bỏ `minor` đơn lẻ 15m và chuẩn hóa `EQH/EQL` + `PDH/PDL` + `NY/London/Asian` giúp Luồng 2 đảo chiều dương mạnh trên `XAU (+0.56R)`, `USDJPY (+0.29R)`, `BTC (+0.27R)`, `EURUSD (+0.12R)`.

## 2026-11-27 04:03 (GMT+7) — Swing Intraday (Cửa sổ 14 ngày)
- Độ phủ (ngày giao dịch): BTC=14.01d, XAU=8.29d (<9.0d, khóa), EURUSD=10.01d, USDJPY=10.00d, EURJPY=10.01d *(Lưu ý: `tuning_backfill.py` lỗi MT5 IPC `-10003` trong sandbox nên dữ liệu dừng tại `2026-11-26 14:30` UTC; riêng XAU `13:03` UTC, TF `9min/45min/3h`)*
- Baseline 14d (n | exp R | L1 exp / L2 exp): BTC=32 | +0.26R (+0.25/+0.27) | XAU=24 | +0.34R (+0.55/-0.09) | EURUSD=13 | +0.04R (-0.03/+0.12) | USDJPY=15 | +0.12R (-0.02/+0.29) | EURJPY=15 | -0.06R (+0.12/-0.22)
- Đã áp dụng: Không đổi tham số nào
- Lý do giữ nguyên / cổng trượt chính: BTC trượt cỡ mẫu đổi/Δexp/ngày (`disp` 1.2 chỉ đổi 1 lệnh, Δexp -0.05R; `eqh_tol` 0.16 chỉ đổi 1 lệnh, Δexp +0.04R); XAU bị khóa do độ phủ `8.29d < 9.0d`; EURUSD trượt Δexp/ΔΣR/ngày (`disp` 0.9 chỉ +0.06R, 1+/1-); USDJPY trượt số lệnh đổi & ngày (`disp` 0.7 đổi 2 lệnh < 3, 1+/0- dù Δexp +0.19R); EURJPY trượt số lệnh đổi & ngày (`disp` 0.7 đổi 2 lệnh < 3, 1+/0- dù Δexp +0.19R).
- Chẩn đoán cấu trúc đáng chú ý (L1/L2/Gate):
  - `min_wick_body_ratio` gần như bão hòa trên cả 5 mã (chỉ quyết định riêng 2/27 nến ở BTC, 1/13 ở USDJPY & EURJPY, 0/13 ở XAU và 0/12 ở EURUSD; phần lớn đã qua nhánh `wick/range >= 0.35`).
  - Luồng 1 tiếp tục vượt trội ở `FVG` so với `ORDER_BLOCK`: BTC `FVG +0.59R (n=17)` vs `OB +0.35R (n=4)`, XAU `FVG +0.62R (n=12)` vs `OB +0.08R (n=5)`, EURJPY `FVG +0.46R (n=8)` vs `OB -1.00R (n=1)`.
  - MFE/MAE & Phiên: Phiên US kéo lùi EURUSD (`-0.44R`, n=7) và EURJPY (`-0.62R`, n=6); ở L2, nhóm LOSS hụt BE (`0.5–1.2R`) chiếm tới `60%` trên XAU và `67%` trên USDJPY, trong khi EURUSD L2 có `100%` lệnh thua chết ngay (`<0.2R`, đặc biệt `micro/eqh_trigger` `60%` Liquidity Run).
  - Live journal 14d (72 sự kiện): 11 tín hiệu bị gate vận hành chặn (`risk_budget` 6, `quote_freshness` 4, `daily_loss` 1), 7 lệnh đã khớp live (`XAU` 4, `BTC` 2, `EURUSD` 1).

## 2026-11-28 04:02 (GMT+7) — Swing Intraday (Cửa sổ 14 ngày)
- Độ phủ (ngày giao dịch): BTC=14.01d, XAU=9.53d, EURUSD=10.01d, USDJPY=10.00d, EURJPY=10.01d *(Lưu ý: `tuning_backfill.py` lỗi MT5 IPC `-10003` trong sandbox và không có quyền chạy ngoài sandbox, nên nến OHLCV giữ mốc `2026-11-26 14:30` UTC cho BTC/EURUSD/USDJPY/EURJPY và `2026-11-27 11:51` UTC cho XAU `9min/45min/3h`)*
- Baseline 14d (n | exp R | L1 exp / L2 exp): BTC=32 | +0.26R (+0.25/+0.27) | XAU=25 | +0.28R (+0.46/-0.09) | EURUSD=13 | +0.04R (-0.03/+0.12) | USDJPY=15 | +0.12R (-0.02/+0.29) | EURJPY=15 | -0.06R (+0.12/-0.22)
- Đã áp dụng: Không đổi tham số nào
- Lý do giữ nguyên / cổng trượt chính: BTC trượt cỡ mẫu đổi/Δexp/ΔΣR/ngày (`disp` 1.2 đổi 1 lệnh, -0.05R; `eqh_tol` 0.16 đổi 1 lệnh, +0.04R; `max_pen` 0.6 +0.01R, 1+/1-); XAU (đạt `9.53d >= 9.0d`) trượt Δexp/ΔΣR/ngày/ổn định 2 nửa tuần (`disp` 0.9 -0.00R, 2+/2-; `eqh_tol` 0.08 chỉ đổi 1 lệnh, +0.05R); EURUSD trượt Δexp/ΔΣR/ngày (`disp` 0.9 +0.06R, 1+/1-); USDJPY trượt số lệnh đổi & ngày (`disp` 0.7 đổi 2 lệnh < 3, 1+/0- dù Δexp +0.19R); EURJPY trượt số lệnh đổi & ngày (`disp` 0.7 đổi 2 lệnh < 3, 1+/0- dù Δexp +0.19R).
- Chẩn đoán cấu trúc đáng chú ý (L1/L2/Gate):
  - `min_wick_body_ratio` gần như bão hòa trên cả 5 mã do nhánh `wick/range >= 0.35`: chỉ quyết định riêng `2/27` nến ở BTC, `1/13` ở USDJPY & EURJPY, `0/14` ở XAU và `0/12` ở EURUSD.
  - Luồng 1 ở `FVG` tiếp tục vượt trội `ORDER_BLOCK`: BTC `FVG +0.59R (n=17)` vs `OB +0.35R (n=4)`, XAU `FVG +0.62R (n=12)` vs `OB -0.10R (n=6)`, EURJPY `FVG +0.46R (n=8)` vs `OB -1.00R (n=1)`.
  - MFE/MAE, Pool & Phiên: Nhóm `micro` (`eqh_trigger`/`eql_trigger`) kéo âm L2 XAU (`-0.61R`, n=7 & `-1.00R`, n=1) và EURUSD `eqh_trigger` có `60%` Liquidity Run (`-0.22R`, n=5); LOSS hụt BE (`0.5–1.2R`) ở L2 chiếm `60%` (XAU) và `67%` (USDJPY), còn phiên US kéo lùi EURUSD (`-0.44R`, n=7) và EURJPY (`-0.62R`, n=6).
  - Live journal 14d (`133` sự kiện): `32` tín hiệu bị gate vận hành chặn (`risk_budget` 14, `daily_loss` 11, `quote_freshness` 4, `circuit_breaker` 3); `12` lệnh đã khớp live (`XAUUSDc` 6, `BTCUSDc` 5, `EURUSDc` 1).

## 2026-11-29 04:03 (GMT+7) — Hybrid Multi-TF (Luồng 1 + Luồng 2 | Cửa sổ 14 ngày)
- Độ phủ (ngày giao dịch): BTC=14.01d, XAU=9.53d, EURUSD=10.01d, USDJPY=10.00d (cache cũ), EURJPY=10.01d *(Lưu ý: `tuning_backfill.py` lỗi MT5 IPC `-10003` trong sandbox và lệnh ngoài sandbox không được cấp quyền, nên nến OHLCV giữ mốc `2026-11-26 14:30 UTC` cho BTC/EURUSD/EURJPY và `2026-11-27 11:51 UTC` cho XAU `9min/45min/3h`; riêng `USDJPYc` vừa chuyển sang `5min/15min/1h` lúc `2026-11-28T06:05 UTC` nên `tuning_build_dataset.py` báo thiếu nến `5min`, phần báo cáo USDJPYc đang đọc dataset cache cũ `2026-11-12 14:30 → 2026-11-26 14:30 UTC`)*
- Baseline 14d (n | exp R | L1 n/exp | L2 n/exp): BTC=22 | +0.11R | 15/+0.23R | 7/-0.14R | XAU=24 | +0.27R | 20/+0.29R | 4/+0.14R | EURUSD=9 | +0.07R | 7/-0.03R | 2/+0.40R | USDJPY=15 (cache) | +0.12R | 8/-0.02R | 7/+0.29R | EURJPY=13 | +0.23R | 7/+0.12R | 6/+0.36R
- Đã áp dụng (L1 & L2): Không đổi tham số nào
- Lý do giữ nguyên / cổng trượt chính (tách rõ L1 & L2):
  - `BTCUSDc`: L1 (`disp` 1.1) ứng viên `0.9` trượt Δexp/ΔΣR/ổn định 2 nửa/ngày (`0+/2-`)/đỉnh nhọn; L2 (`max_pen` 0.7, `min_wick` 1.1, `eqh_tol` 0.12) đổi `0` lệnh (`<3`), Δexp `+0.00R`; `swing_left` (`3`) trượt `Δexp +0.09R` & ngày (`2+/2-`).
  - `XAUUSDc`: L1 (`disp` 1.0) ứng viên `1.2` trượt Δexp `-0.02R`, ΔΣR `-0.77R`, nửa sau `-0.23R`, ngày (`2+/2-`), đỉnh nhọn; L2 (`max_pen` 0.7, `min_wick` 1.1, `eqh_tol` 0.12) đổi `0` lệnh (`n_l2=4 < 8`); `swing_left` (`3`) trượt `Δexp -0.35R`, `1+/7-`.
  - `EURUSDc`: Cỡ mẫu gộp `n=9 < 12` (`L1=7 < 8`, `L2=2 < 8`) và thiếu nửa sau (`h2=null`); L1 (`disp` 0.8) ứng viên `0.9` trượt `n`, `Δexp +0.10R`, `ΔΣR +0.71R`, `1+/1-`; L2 đổi `0` lệnh; `swing_left` (`3`) trượt `Δexp -0.23R`.
  - `USDJPYc` *(cache)*: L1 (`disp` 0.85) ứng viên `0.7` (`Δexp +0.19R`) trượt số lệnh đổi (`2 < 3`) & ngày (`1+/0-`); L2 (`max_pen` 0.7, `min_wick` 1.1, `eqh_tol` 0.12) đổi `0–1` lệnh, `Δexp +0.00R/+0.04R`; `swing_left` (`3`) trượt `Δexp -0.59R`, `3+/6-`.
  - `EURJPYc`: L1 (`disp` 0.85) ứng viên `0.7` trượt `Δexp +0.10R`, `ΔΣR +1.00R`, ngày (`1+/0-`); L2 (`max_pen` 0.7, `min_wick` 1.1, `eqh_tol` 0.12) đổi `0` lệnh (`n_l2=6 < 8`); `swing_left` (`2`) trượt `Δexp -0.45R`, `1+/5-`.
- Chẩn đoán cấu trúc đáng chú ý (L1 POI Retest & L2 Liquidity Sweep / Gate):
  - Luồng 1 (`OB` vs `FVG` & `mss_ratio`): `FVG` vượt trội `ORDER_BLOCK` trên BTC (`+0.78R, n=17` vs `+0.35R, n=4`), XAU (`+0.46R, n=14` vs `-0.10R, n=6`) và EURJPY (`+0.45R, n=8` vs `-1.00R, n=1`); trung vị `mss_ratio` (p50) đạt `0.88–1.06` trên 5 mã, tỷ lệ kích hoạt bằng SFP nội bộ đạt `7/26` (BTC) và `5/26` (XAU).
  - Luồng 2 (`pen_atr` & Liquidity Run): Cú quét xuyên sâu tiếp tục dính Liquidity Run (LOSS MFE `<0.2R`) ở BTC dải `(0.4, 0.6]` (`67%`, `-1.00R`, `n=3`), XAU `(0.8, 1.0]` (`100%`, `-1.00R`, `n=1`) và EURJPY `(0.4, 0.6]` (`100%`, `-1.00R`, `n=1`), trong khi EURJPY `(0.0, 0.2]` đạt `+1.33R (n=6)`.
  - Hiệu lực tham số L2: `min_wick_body_ratio` bị nhánh OR `wick/range >= 0.35` lấn át (chỉ quyết định riêng `2/12` nến BTC, `0/6` XAU, `0/8` EURUSD, `1/13` USDJPY, `1/10` EURJPY); ứng viên quét cụm `EQH/EQL` tập trung ở USDJPY (`9`), BTC (`3`), XAU (`1`) và `0` trên EURUSD/EURJPY.
  - MFE/MAE & Phiên: Nhóm LOSS hụt BE (`0.5–1.2R`) ở L2 còn cao trên XAU (`50%`) và USDJPY (`67%`), còn L1 LOSS chết ngay (`<0.2R`) cao ở BTC (`57%`) và EURUSD (`50%`); phiên US kéo lùi EURUSD (`-0.53R`, `ΣR=-3.20R`, `n=6`).
  - Live journal 14d (`135` sự kiện): `32` tín hiệu bị gate vận hành chặn (`risk_budget` 14, `daily_loss` 11, `quote_freshness` 4, `circuit_breaker` 3); `13` lệnh đã khớp live (`BTCUSDc` 6, `XAUUSDc` 6, `EURUSDc` 1).

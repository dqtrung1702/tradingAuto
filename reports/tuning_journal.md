# NHẬT KÝ KIỂM ĐỊNH & TINH CHỈNH THAM SỐ SMC (SWING INTRADAY 14 NGÀY)

## 2026-11-26 22:40 (GMT+7) — Khởi tạo chuẩn Swing Intraday (Cửa sổ 14 ngày, Key Liquidity v6)
- Độ phủ (ngày giao dịch): BTC=14.01d, XAU=9.59d, EURUSD=10.01d, USDJPY=10.00d, EURJPY=10.01d
- Baseline 14d (n | exp R | L1 exp / L2 exp): BTC=32 | +0.26R (+0.25/+0.27) | XAU=21 | +0.38R (+0.24/+0.56) | EURUSD=13 | +0.04R (-0.03/+0.12) | USDJPY=15 | +0.12R (-0.02/+0.29) | EURJPY=15 | -0.06R (+0.12/-0.22)
- Đã áp dụng: Thiết lập baseline Swing Intraday `15min / 1h / 4h` + Key Liquidity Engine v6 (`ΣR = +17.57R` trên 5 mã)
- Lý do giữ nguyên / cổng trượt chính: Toàn bộ 5 mã đang ở trạng thái cân bằng sau hiệu chỉnh khởi đầu (`0` đề xuất vượt 7 cổng).
- Chẩn đoán cấu trúc đáng chú ý (L1/L2/Gate): Lọc bỏ `minor` đơn lẻ 15m và chuẩn hóa `EQH/EQL` + `PDH/PDL` + `NY/London/Asian` giúp Luồng 2 đảo chiều dương mạnh trên `XAU (+0.56R)`, `USDJPY (+0.29R)`, `BTC (+0.27R)`, `EURUSD (+0.12R)`.

# TODO: Nhận diện chế độ thị trường & thích nghi tham số

**Ghi chú ngày:** 2026-12-17 — **Bắt đầu làm:** tuần sau (từ thứ Hai 2026-12-21)

## Mục tiêu
Bot nhận biết Trend / Chop (giật cục) / Quiet (im lặng) / Volatile để lọc hoặc điều chỉnh tham số, tăng PF và giảm MaxDD.

## Đã có sẵn trong code
- `app/liquidity_context.py`: `get_symbol_regime_volatility`, `get_symbol_regime_atr_15m`
- `app/liquidity.py`: `_detect_market_regime`
- `app/smc_auto.py`, `app/experimental_flows.py`: đang dùng `reg_atr15`

## Kế hoạch
1. Script trong `scratch/` gắn nhãn chế độ cho mọi lệnh Backtest True Live-Parity:
   - Trend/Chop: ADX(14) hoặc Efficiency Ratio (Kaufman) trên 1h/15m
   - Quiet/Volatile: phân vị ATR% 30–60 ngày
   - (Tuỳ chọn) đếm BOS so với CHoCH gần đây
2. Bảng `Net R / PF / Win% / MaxDD` theo chế độ và theo từng luồng.
3. Nếu có chế độ lỗ rõ ràng: mô phỏng gate/giảm risk, so sánh Baseline với Đề xuất (kèm `Saved SL` so với `Clipped Win`).
4. Phương án thích nghi, thử theo thứ tự:
   - Gate theo chế độ (tắt luồng / giảm risk ở Chop, Quiet)
   - SL/TP/Trailing scale theo ATR
   - Bảng tham số riêng theo chế độ (chỉ khi 2 cách trên chưa đủ)

## Ràng buộc (AGENTS.md mục 2)
- Chỉ dùng nến đã đóng, không look-ahead; thêm hysteresis tránh đổi chế độ liên tục.
- Tối đa 2–3 chế độ, ngưỡng nằm trong vùng phẳng (Plateau).
- Walk-Forward ổn định giữa Half-1 và Half-2; `Rejected Expectancy < 0`.
- Đối xứng BUY và SELL; đồng bộ Live ↔ `scripts/backtest_live_parity.py`.
- Chỉ áp dụng vào `app/` khi thắng rõ ràng, nếu không thì báo cáo để người dùng quyết định.

## Cần chốt khi bắt đầu
- Phạm vi: toàn bộ 24 luồng hay một số luồng
- Khoảng thời gian dữ liệu backtest

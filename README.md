# Liquidity Radar

Thu thập tick (min/max mỗi giây), resample đa khung, dựng swing Fractal/ZigZag + ATR buffer để tạo vùng thanh khoản/kháng cự-hỗ trợ, kết hợp Fibonacci & phân kỳ, và hiển thị trên webapp candlestick.

## Tính năng chính
- **Ingest tick → parquet**: lấy dữ liệu từ MT5, giữ min/max mỗi giây, tự động dọn file quá **90 ngày (≈ 3 tháng)**.
- **Resample sẵn**: 9m / 45m / 6h / 1d (kèm 1h/4h nội bộ) với ATR, EMA 50/200, RSI, MACD.
- **Swing & zones**:
  - Fractal (2-2) + ZigZag (depth 12, deviation 0.15%) để tìm swing high/low.
  - Buffer ATR cho liquidity/supply-demand; hợp nhất vùng chồng lấn.
  - Nhận diện **tích luỹ** (ATR percentile thấp + tick_count cao), **cây quét** quanh swing gần nhất (±0.3 ATR), pivot N phiên.
  - **Fibonacci** retracement (38.2/50/61.8/78.6) và extension (127/141/161/200) chuyển thành vùng giá.
  - **Phân kỳ** RSI giữa các swing high/low, ưu tiên nếu sát mức Fib quan trọng.
  - **Bias xu hướng**: EMA50/200 + cấu trúc HH/HL vs LH/LL trên 4H & 1H.
- **Sinh chú thích**: liệt kê vùng từ dưới lên với bias/trend/khuyến nghị chờ chạm/phá, thêm cảnh báo “cây quét” gần nhất.
- **Webapp**: Lightweight Charts hiển thị nến, overlay vùng/Fib, danh sách zone & chú thích realtime.

## Cài đặt nhanh
```bash
cd tradingAuto
python -m venv .venv
source .venv/bin/activate  # hoặc .venv\Scripts\activate trên Windows
pip install -r requirements.txt
```

## Lệnh CLI
Chạy với `python -m app.cli <command> [options]`.

- **Ingest realtime** (min/max mỗi giây, dọn retention tự động):
  ```bash
  python -m app.cli ingest-live --symbol XAUUSD
  ```
  > Cần MetaTrader5 cài trên máy, terminal đang chạy và thư viện `MetaTrader5`.

- **Backfill lịch sử**:
  ```bash
  python -m app.cli backfill --symbol XAUUSD --start 2025-09-01 --end 2025-12-01 --chunk 5
  ```

- **Phân tích offline & in zones**:
  ```bash
  python -m app.cli analyze --symbol XAUUSD
  ```

- **Webapp**:
  ```bash
  python -m app.cli serve --reload  # default host 0.0.0.0:8000
  # Mở trình duyệt: http://localhost:8000
  ```

## Cách tính zone & annotation
- **Liquidity/supply-demand**: swing high/low → buffer = ATR * `atr_buffer_mult` (mặc định 0.3). High → bias SELL, Low → bias BUY.
- **Accumulation**: ATR dưới `atr_percentile` (mặc định 30%) + tick_count >= median → gom range, tạo zone “Range tích luỹ”.
- **Sweep**: swing cao/thấp gần nhất ± `sweep_buffer_atr` (mặc định 0.3 ATR) để phát hiện “cây quét”.
- **Pivot merge**: pivot gần nhất (Fractal/ZigZag) hợp nhất nếu chồng lấn trong sai số `touch_tolerance_ratio` (0.1% giá).
- **Fibonacci**: lấy leg gần nhất (Low→High hoặc High→Low) để dựng retracement/extension, overlay làm zone mỏng.
- **Divergence**: kiểm tra 2 swing high/low cuối với RSI; nếu phân kỳ và sát mức Fib sẽ ghi chú.
- **Bias**: EMA50/200 và cấu trúc HH/HL vs LH/LL trên H4/H1. H4 ưu tiên, H1 là tie-breaker.

## Cấu trúc code
- `app/config.py`: thông số ingest/analysis/web, retention_days, ATR buffers, Fib list.
- `app/ingestion.py`: MT5 feed, downsample per-second, purge cũ.
- `app/indicators.py`: resample ticks, EMA/ATR/RSI/MACD, fractal & zigzag.
- `app/liquidity.py`: tạo swings, zones, Fib, sweep, chú thích, build snapshot.
- `app/analyzer.py`: load parquet window + trả snapshot.
- `app/main.py`: FastAPI API `/api/snapshot` + trang web chart.
- `app/parquet_store.py`: đọc/ghi parquet và dọn file cũ.

## Gợi ý vận hành
- Ingest/backfill xong hãy chạy `analyze` để kiểm tra zones trước khi mở webapp.
- Nếu muốn giữ dữ liệu lâu hơn, chỉnh `retention_days` trong `.env` hoặc `app/config.py`.
- Webapp tự refresh snapshot mỗi 20s; chọn timeframe ngay trên giao diện (9m/45m/6h/1d).

## Yêu cầu môi trường
- Python 3.10+
- MetaTrader5 (chỉ khi cần ingest/backfill trực tiếp). Parquet được lưu tại `data/parquet_ticks/<SYMBOL>/YYYYMMDD.parquet`.

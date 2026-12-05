## 2026-12-03 04:00 (GMT+7) — Hybrid Multi-TF (Luồng 1 + Luồng 2 | Cửa sổ 14 ngày) — DỪNG DO LỖI PIPELINE
- Trạng thái: `scripts/tuning_run.py` trả về mã lỗi `1` — **DỪNG NGAY**, không phân tích trên dữ liệu cũ và **không** gọi `scripts/update_smc_params.py`.
- Lỗi 1 (Backfill MT5): `scripts/tuning_backfill.py` thất bại trên cả 5 mã (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `GBPUSDc`) với lỗi `MT5 initialize thất bại: -10003 IPC initialize failed, MetaTrader 5 x64 not found` trong môi trường sandbox (và lệnh chạy ngoài sandbox bị từ chối quyền), nên không kéo được dữ liệu OHLCV mới từ MT5.
- Lỗi 2 (`tuning_report.py`): Do `tuning_backfill.py` bắt ngoại lệ theo từng mã và vẫn trả về `0`, pipeline đi tiếp tới `scripts/tuning_report.py` và thoát với mã lỗi `1` do `KeyError: 'l2_swing_left'` tại dòng 272 (`limit = RULES["step_limit"][name]`). Trong `scripts/tuning_report.py` đang có `l2_swing_left` và `l2_buffer_atr_mult` trong `CLI_FLAG`/`PARAM_FLOW`, chưa có trong `TUNING_RULES["step_limit"]` tại `app/configs/strategy_constants.py`.
- Đã áp dụng (L1 & L2): Không đổi tham số nào.


## 2026-12-04 04:00 (GMT+7) — Hybrid Multi-TF (Luồng 1 + Luồng 2 | Cửa sổ 14 ngày) — DỪNG DO LỖI PIPELINE
- Trạng thái: `scripts/tuning_run.py` trả về mã lỗi `1` — **DỪNG NGAY**, không phân tích trên dữ liệu cũ và **không** gọi `scripts/update_smc_params.py`.
- Lỗi 1 (Backfill MT5): `scripts/tuning_backfill.py` thất bại trên cả 5 mã (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `GBPUSDc`) với lỗi `MT5 initialize thất bại: -10003 IPC initialize failed, MetaTrader 5 x64 not found` trong môi trường sandbox (và lệnh `scripts/tuning_backfill.py` chạy ngoài sandbox bị từ chối quyền), nên không kéo được dữ liệu OHLCV mới từ MT5.
- Lỗi 2 (Build dataset & `tuning_report.py`): Do `tuning_backfill.py` bắt ngoại lệ theo từng mã và vẫn trả về `0`, pipeline đi tiếp tới `scripts/tuning_build_dataset.py` (lỗi trên `BTCUSDc`: `RuntimeError: Thiếu nến 5min của BTCUSDc: hãy chạy scripts/tuning_backfill.py trước.`), rồi `scripts/tuning_report.py` thoát với mã lỗi `1` do `KeyError: 'l2_swing_left'` tại dòng 272 (`limit = RULES["step_limit"][name]`). Trong `scripts/tuning_report.py` đang có `l2_swing_left` và `l2_buffer_atr_mult` trong `CLI_FLAG`/`PARAM_FLOW`, chưa có trong `TUNING_RULES["step_limit"]` tại `app/configs/strategy_constants.py`.
- Đã áp dụng (L1 & L2): Không đổi tham số nào.


## 2026-12-05 04:00 (GMT+7) — Hybrid Multi-TF (Luồng 1 + Luồng 2 | Cửa sổ 14 ngày) — DỪNG DO LỖI PIPELINE
- Trạng thái: **DỪNG NGAY** ở Bước 1 theo quy trình xử lý sự cố; không phân tích trên dữ liệu cũ, không đọc/cập nhật khuyến nghị và **không** gọi `scripts/update_smc_params.py`.
- Lỗi Backfill MT5: `scripts/tuning_backfill.py` thất bại trên cả 5 mã (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `GBPUSDc`) với lỗi `MT5 initialize thất bại: -10003 IPC initialize failed, MetaTrader 5 x64 not found` khi chạy trong sandbox; khi thử chạy riêng `scripts/tuning_backfill.py` ngoài sandbox thì bị từ chối quyền thực thi (`permission check failed / user denied permission`).
- Lỗi Build dataset: Do `tuning_backfill.py` bắt ngoại lệ theo từng mã và trả về `0`, `scripts/tuning_run.py` đi tiếp sang `scripts/tuning_build_dataset.py` và thất bại trên `BTCUSDc` (`RuntimeError: Thiếu nến 5min của BTCUSDc: hãy chạy scripts/tuning_backfill.py trước.`), tác vụ bị hủy sau >180s trước khi chạy tới `scripts/tuning_report.py`.
- Đã áp dụng (L1 & L2): Không đổi tham số nào.

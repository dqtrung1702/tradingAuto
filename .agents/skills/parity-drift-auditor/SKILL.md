---
name: parity-drift-auditor
description: >-
  Quy trình và bộ công cụ kiểm toán sai lệch khớp lệnh thực tế Live/Paper so với Backtest True Live-Parity (tools/parity_drift_audit.py) cho hệ thống RadarTrading 34 luồng. Kích hoạt skill này sau khi cập nhật logic chiến lược/rủi ro, khi đối chiếu kết quả vận hành thực tế với backtest (AGENTS.md Mục 2.4 & 3.1), hoặc khi nghi ngờ trượt khớp, lệch vòng đời BE/Trailing hay lệch code giữa app/ và scripts/backtest_live_parity.py.
---

# Parity Drift Auditor — Kiểm toán Đồng bộ `Live ↔ Backtest 1:1`

Skill này tự động hóa quy định **Mục 2.4 & 3.1** trong [AGENTS.md](../../../AGENTS.md): đối chiếu từng vị thế đã đóng và đang mở trên toàn bộ **35 kho SQLite** (`data/paper_trading.sqlite3` + 34 kho Paper cô lập, kể cả các luồng vừa chuyển đổi chế độ `LIVE ⇄ PAPER` giữa kỳ) với manifest của [backtest_live_parity.py](../../../scripts/backtest_live_parity.py).

## 1. Khi nào cần kích hoạt

1. **Sau mọi đợt nâng cấp chiến lược, bộ lọc hoặc quản trị rủi ro:** Xác nhận `app/` và `scripts/backtest_live_parity.py` không phát sinh bất kỳ `LOGIC_PARITY_ALERT` nào.
2. **Kiểm tra sức khỏe thực thi định kỳ:** Đo mức trượt giá khớp thực tế (`EXECUTION_COST_DRIFT`) và chênh lệch vòng đời thoát lệnh (`LIFECYCLE_DRIFT`) trên dữ liệu MT5 Live / Paper.
3. **Truy vết lệnh thiếu / lệnh thừa:** Khi người dùng hỏi vì sao một tín hiệu có trên Backtest nhưng không vào lệnh thực tế (hoặc ngược lại).

---

## 2. Lệnh Vận hành Chuẩn (100% Read-Only đối với SQLite)

### Chế độ A — Chạy Backtest mới có nạp `OPEN-CARRY` rồi đối chiếu ngay
```powershell
.venv\Scripts\python.exe tools/parity_drift_audit.py --run-backtest --days 7 --strict
```

Hoặc chỉ định mốc giờ Việt Nam và lọc riêng cụm luồng cần kiểm tra:
```powershell
.venv\Scripts\python.exe tools/parity_drift_audit.py --run-backtest --since-vn "2026-12-10 00:00" --symbols XAUUSDc,BTCUSDc --flows X1,X2,X5,B1 --strict
```

### Chế độ B — Đối chiếu trực tiếp từ một Manifest `run_*.json` có sẵn
```powershell
.venv\Scripts\python.exe tools/parity_drift_audit.py --manifest data/backtest_runs/run_xxxx.json --strict
```

- **Báo cáo JSON chi tiết:** `scratch/parity_audits/latest_drift.json` (tùy biến qua `--out-json`).
- **Báo cáo bảng Markdown:** `reports/parity_drift_latest.md` (tùy biến qua `--out-md`).
- **Cờ `--strict`:** Trả `exit code 0` khi `LOGIC_PARITY_ALERT == 0`, trả `exit code 2` ngay khi phát hiện `>= 1` sai lệch logic không giải thích được.

---

## 3. Bảng Giải mã 5 Nhóm Sai lệch & Khoanh vùng File Kiểm tra

Thuật toán ghép cặp tối ưu theo `(flow_id, side)` với dung sai thời gian mở lệnh `|entry_db - entry_bt| <= max(10min, 2 * trigger_tf_delta)`:

| Nhóm phân loại | Điều kiện nhận diện | Bản chất nhân quả | Hành động & File cần khoanh vùng |
| :--- | :--- | :--- | :--- |
| **`MATCHED_CLEAN`** | Khớp cặp, cùng `outcome`, `\|r_db - r_bt\| <= 0.15` và độ trượt giá vào `<= 0.10R` | Đồng bộ hoàn hảo `1:1` cả tín hiệu lẫn vòng đời | Không cần xử lý (`PASS`). |
| **`EXECUTION_COST_DRIFT`** | Khớp thời điểm & cùng `outcome`, nhưng trượt giá khớp `> 0.10R` hoặc `\|r_db - r_bt\| > 0.15` | Giãn spread thực tế, trượt khớp tick đầu nến hoặc fallback OHLC | Kiểm tra `spread_cost` / `slippage_cost` trong `app/configs/risk_profiles.py` và độ phủ `data/parquet_ticks/<SYMBOL>/`. |
| **`LIFECYCLE_DRIFT`** | Khớp điểm vào lệnh nhưng khác kết quả thoát (`BE` vs `SL`, `TRAIL` vs `TP`...) | Chênh vài tick chạm mốc `+1.2R BE` / `85% TP` / `Pre-News Shield`, hoặc lệch vòng đời quản lý lệnh | Kiểm tra `app/live_trading.py`, `app/smc_risk.py` (`check_break_even_trigger`, `check_momentum_tp_extension`, `check_defensive_profit_lock`, `check_pre_news_shield`) đối chiếu với vòng lặp tick trong `scripts/backtest_live_parity.py`. |
| **`BT_ONLY_DATA_OR_GATE`** | Có trong Backtest, không có trong DB, rơi vào: `tick_gap > 120s`, `news_blackout`, ngắt mạch ngày `-3.0R`, cooldown `4h` BTC SL, hoặc luồng đang bận lệnh nối ca (`OPEN-CARRY`) | Chặn hợp lệ bởi cổng bảo vệ danh mục / tin đỏ hoặc mất kết nối quote MT5 tạm thời | Hợp lệ về mặt kiến trúc. Kiểm tra `data/daily_liquidity_map.json`, `scripts/portfolio_replay.py`, hoặc chất lượng kết nối MT5 nếu `tick_gap > 120s` lặp lại dày. |
| **`LOGIC_PARITY_ALERT`** (`BT_ONLY_UNEXPLAINED` / `DB_ONLY_UNEXPLAINED`) | Lệnh chỉ xuất hiện một phía mà **không** giải thích được bằng gap tick hay cổng rủi ro | **Cảnh báo ưu tiên cao:** Lệch logic phát hiện POI/trigger, lệch khung thời gian, lệch tham số override SQLite hoặc look-ahead | **Bắt buộc điều tra ngay:** Soát đối xứng `1:1` giữa `app/smc_auto.py`, `app/experimental_flows.py`, `app/smc_strategy.py` và hàm `backtest_*_flow` tương ứng trong `scripts/backtest_live_parity.py`; kiểm tra cấu hình SSOT qua `radartrading_get_roster_ssot`. |

---

## 4. Ghi Nhật ký Điều tra (bắt buộc theo `AGENTS.md` Mục 2.6)

Khi phiên kiểm toán vượt ra ngoài ca Daily Ops định kỳ (điều tra sâu `LOGIC_PARITY_ALERT` / `LIFECYCLE_DRIFT`, sửa đồng bộ `app/ ↔ scripts/backtest_live_parity.py`), kết thúc bằng:
```powershell
.venv\Scripts\python.exe scripts/research_journal.py add --kind parity_investigation --flows B7 --title "..." --hypothesis "..." --verdict <ADOPTED|REJECTED|INCONCLUSIVE|IN_PROGRESS|MONITOR> --summary "Nguyên nhân gốc + cách xử lý" --artifacts scratch/parity_audits/<run>.json
```

---

## 5. Phối hợp qua Agent Bus (`tools/agent_bus.py`)

1. **Nhận việc:** `.venv\Scripts\python.exe tools/agent_bus.py task claim --kind parity_investigation --agent parity-auditor` (task do `build` tự tạo từ `LOGIC_PARITY_ALERT`, `LIFECYCLE_DRIFT`, `PROMOTE_READY`). Nạp ngữ cảnh bằng `context_cmd` của task (`agent_bus.py card --flows <F>`) và `agent_bus.py detail --flow <F> --section parity` thay vì đọc toàn bộ `latest_drift.json`.
2. **Khóa parity & Hạ cờ sau điều tra:** Luồng có `LOGIC_PARITY_ALERT` bị khóa áp tham số (`scripts/update_smc_params.py` exit `4`). Khóa tự mở khi (a) một lần parity mới hơn phủ luồng đó với `LOGIC_PARITY_ALERT == 0`, hoặc (b) có mục `research_journal` `kind=parity_investigation` ghi đích danh luồng với verdict `ADOPTED` / `REJECTED` / `MONITOR` sau thời điểm khóa, rồi chạy lại `agent_bus.py build` (cờ trên Flow Card tự hạ xuống `PARITY_RESOLVED_PENDING_REAUDIT` mức `info` cho tới lần chạy parity tiếp theo). Nếu đã vá code đồng bộ, khuyến nghị chạy lại `tools/parity_drift_audit.py --run-backtest ...` ghi mới `scratch/parity_audits/latest_drift.json` rồi gọi `tools/agent_bus.py build --quiet` để xóa hẳn cảnh báo cũ.
3. **Đóng việc (bắt buộc có bằng chứng & đúng chủ sở hữu claim):** `.venv\Scripts\python.exe tools/agent_bus.py task complete --id <T...> --journal-id <rj_...> --agent parity-auditor` — từ chối nếu task đang được giữ bởi agent khác, hoặc mục nhật ký không tồn tại, không phủ luồng, sai loại, chưa kết luận (`IN_PROGRESS`) hay ghi trước khi task được tạo.

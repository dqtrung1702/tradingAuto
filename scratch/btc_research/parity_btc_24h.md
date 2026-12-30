# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`PASS`)

- **Thời điểm kiểm toán (UTC):** `2026-12-25T07:42:14+00:00`
- **Manifest Run ID:** `run_20261225T074213Z_54f1ec06`
- **Config SHA-256:** `54f1ec0693a3e8c18ad83df0661a2b5448ef05482dc4b0b551b68d7b7439b541`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261225T074213Z_54f1ec06.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-23T21:00:00+00:00` -> `2026-12-25T07:42:13.654000+00:00`
- **Tổng lệnh Backtest / DB:** `6` BT | `3` DB | `3` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **3** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **0** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **3** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **0** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=0`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B2` | `BTCUSDc` | 1 | 0 | 0 | 0 | 1 | **0** |
| `B5` | `BTCUSDc` | 2 | 1 | 0 | 0 | 1 | **0** |
| `B7` | `BTCUSDc` | 1 | 0 | 0 | 0 | 1 | **0** |
| `B8` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B9` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

_0 cảnh báo lệch logic (`100% Parity Clean / Explained`)._

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-24T08:55:00+00:00` | `- vs TRAIL` | `- vs +0.96R` | tick_gap_gt_120s (26259.0s) |
| `B5` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-24T16:30:00+00:00` | `- vs TP` | `- vs +1.60R` | timeframe_migrated_after_signal (param_changes trigger_tf:20min->15min at 2026-12-25T07:32:39.433193+00:00) |
| `B2` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-25T03:45:00+00:00` | `- vs OPEN` | `- vs +0.27R` | timeframe_migrated_after_signal (param_changes trigger_tf:45min->15min at 2026-12-25T07:32:29.193055+00:00) |

# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`PASS`)

- **Thời điểm kiểm toán (UTC):** `2026-12-27T00:27:13+00:00`
- **Manifest Run ID:** `run_20261227T002713Z_79e9d430`
- **Config SHA-256:** `79e9d43025201f4467a8932a73fbe08f19dc210e76632cc4e24af97f52ffb98e`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261227T002713Z_79e9d430.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-24T00:27:00.704283+00:00` -> `2026-12-27T00:27:13.089000+00:00`
- **Tổng lệnh Backtest / DB:** `5` BT | `4` DB | `4` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **3** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **1** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **1** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **0** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=0`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B11` | `BTCUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `B2` | `BTCUSDc` | 3 | 1 | 0 | 1 | 1 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

_0 cảnh báo lệch logic (`100% Parity Clean / Explained`)._

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B2` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-25T03:45:00+00:00` | `- vs TP` | `- vs +1.67R` | timeframe_migrated_after_signal (param_changes trigger_tf:45min->15min at 2026-12-25T07:32:29.193055+00:00) |
| `B2` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-25T08:00:01.685000+00:00` | `SL vs TRAIL` | `-0.01R vs +1.01R` | exit_outcome_mismatch: db=SL (-0.01R) vs bt=TRAIL (+1.01R) |

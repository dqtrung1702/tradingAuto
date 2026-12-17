# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-16T23:30:54+00:00`
- **Manifest Run ID:** `run_20261216T233053Z_4902f7ad`
- **Config SHA-256:** `4902f7adbf817ce1f0a218830b0dcd4e10a3c6b9918b7c0fc6eda691dd8049ba`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261216T233053Z_4902f7ad.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-15T23:30:22.451387+00:00` -> `2026-12-16T23:30:53.921000+00:00`
- **Tổng lệnh Backtest / DB:** `11` BT | `12` DB | `11` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **3** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **5** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **3** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **0** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **1** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=1`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `B2` | `BTCUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `B5` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B7` | `BTCUSDc` | 2 | 0 | 0 | 1 | 0 | **1** |
| `E3` | `EURUSDc` | 1 | 0 | 0 | 1 | 0 | **0** |
| `J1` | `USDJPYc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `O2` | `USOILc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `X2` | `XAUUSDc` | 1 | 0 | 0 | 1 | 0 | **0** |
| `X7` | `XAUUSDc` | 2 | 0 | 2 | 0 | 0 | **0** |
| `X8` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T00:40:02.312000+00:00` | `44516.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=148668315) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T06:00:04.083000+00:00` | `TRAIL vs TRAIL` | `+1.37R vs +1.63R` | |r_db-r_bt|=0.27R > 0.15R |
| `B1` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T06:20:02.781000+00:00` | `TRAIL vs TRAIL` | `+0.69R vs +0.86R` | |r_db-r_bt|=0.17R > 0.15R |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T09:05:01.428000+00:00` | `TP vs TRAIL` | `+1.21R vs +1.49R` | exit_outcome_mismatch: db=TP (+1.21R) vs bt=TRAIL (+1.49R) |
| `E3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T10:30:02.167000+00:00` | `TP vs TRAIL` | `+1.35R vs +0.99R` | exit_outcome_mismatch: db=TP (+1.35R) vs bt=TRAIL (+0.99R) |
| `X7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T12:00:30.053000+00:00` | `TP vs TP` | `+1.95R vs +1.40R` | entry_slip=0.24R (+3.095); |r_db-r_bt|=0.55R > 0.15R |
| `X7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T14:45:01.668000+00:00` | `TRAIL vs TRAIL` | `+1.33R vs +0.89R` | entry_slip=0.28R (+4.942); |r_db-r_bt|=0.44R > 0.15R |
| `B7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T15:05:02.370000+00:00` | `TRAIL vs BE` | `+0.80R vs +0.04R` | exit_outcome_mismatch: db=TRAIL (+0.80R) vs bt=BE (+0.04R) |
| `O2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-16T17:35:01.731000+00:00` | `TRAIL vs TRAIL` | `+0.30R vs +0.93R` | |r_db-r_bt|=0.63R > 0.15R |

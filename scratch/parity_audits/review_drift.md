# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-18T21:20:42+00:00`
- **Manifest Run ID:** `run_20261218T212041Z_bc701c7c`
- **Config SHA-256:** `bc701c7c5aafe0341bfcd28337cd8bf3a7ba5628113e08a729c91e018b80dda0`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261218T212041Z_bc701c7c.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-14T21:19:05.333135+00:00` -> `2026-12-18T21:20:41.208000+00:00`
- **Tổng lệnh Backtest / DB:** `38` BT | `37` DB | `35` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **23** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **7** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **5** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **1** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **4** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=2`, `DB_ONLY=2`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `B2` | `BTCUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `B3` | `BTCUSDc` | 2 | 1 | 0 | 0 | 0 | **1** |
| `B4` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B5` | `BTCUSDc` | 3 | 3 | 0 | 0 | 0 | **0** |
| `B7` | `BTCUSDc` | 2 | 0 | 0 | 1 | 0 | **1** |
| `E1` | `EURUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `E2` | `EURUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `E3` | `EURUSDc` | 2 | 0 | 1 | 1 | 0 | **0** |
| `G1` | `GBPUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `J1` | `USDJPYc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `O2` | `USOILc` | 3 | 0 | 1 | 1 | 0 | **1** |
| `T1` | `USTECc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X1` | `XAUUSDc` | 5 | 3 | 0 | 1 | 0 | **1** |
| `X2` | `XAUUSDc` | 1 | 0 | 0 | 1 | 0 | **0** |
| `X3` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X4` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X5` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X6` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X7` | `XAUUSDc` | 4 | 2 | 2 | 0 | 0 | **0** |
| `X8` | `XAUUSDc` | 3 | 2 | 0 | 0 | 1 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T08:20:00.671000+00:00` | `3701.04` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=145140661) but missing in backtest manifest. |
| `B3` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:18:00+00:00` | `44669.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `O2` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:35:00+00:00` | `75.842` | `TRAIL` | `+0.93R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T00:40:02.312000+00:00` | `44516.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=148668315) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `X8` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-15T18:00:00+00:00` | `- vs SL` | `- vs -1.00R` | live_journal_blocked:risk_budget (Risk budget cannot support the symbol's minimum volume.) |
| `B2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T06:00:04.083000+00:00` | `TRAIL vs TRAIL` | `+1.33R vs +1.63R` | |r_db-r_bt|=0.30R > 0.15R |
| `B1` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T06:20:02.781000+00:00` | `TRAIL vs TRAIL` | `+0.67R vs +0.86R` | |r_db-r_bt|=0.19R > 0.15R |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T09:05:01.428000+00:00` | `TP vs TRAIL` | `+1.18R vs +1.49R` | exit_outcome_mismatch: db=TP (+1.18R) vs bt=TRAIL (+1.49R) |
| `E3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T10:30:02.167000+00:00` | `TP vs TRAIL` | `+1.31R vs +0.98R` | exit_outcome_mismatch: db=TP (+1.31R) vs bt=TRAIL (+0.98R) |
| `X7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T12:00:30.053000+00:00` | `TP vs TP` | `+1.90R vs +1.40R` | entry_slip=0.24R (+3.095); |r_db-r_bt|=0.50R > 0.15R |
| `X7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T14:45:01.668000+00:00` | `TRAIL vs TRAIL` | `+1.29R vs +0.89R` | entry_slip=0.28R (+4.942); |r_db-r_bt|=0.40R > 0.15R |
| `B7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T15:05:02.370000+00:00` | `TRAIL vs BE` | `+0.78R vs +0.04R` | exit_outcome_mismatch: db=TRAIL (+0.78R) vs bt=BE (+0.04R) |
| `O2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-16T17:35:01.731000+00:00` | `TRAIL vs TRAIL` | `+0.29R vs +0.93R` | |r_db-r_bt|=0.64R > 0.15R |
| `X1` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-17T07:50:01.379000+00:00` | `BE vs SL` | `+0.06R vs -1.00R` | exit_outcome_mismatch: db=BE (+0.06R) vs bt=SL (-1.00R) |
| `O2` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-17T13:00:01.777000+00:00` | `TRAIL vs BE` | `+0.79R vs +0.06R` | exit_outcome_mismatch: db=TRAIL (+0.79R) vs bt=BE (+0.06R) |
| `E3` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T09:00:03.689000+00:00` | `TRAIL vs TRAIL` | `+0.77R vs +1.41R` | |r_db-r_bt|=0.65R > 0.15R |
| `E2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T12:30:34.961000+00:00` | `TRAIL vs TRAIL` | `+0.84R vs +1.46R` | |r_db-r_bt|=0.61R > 0.15R |

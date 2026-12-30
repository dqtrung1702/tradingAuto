# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-22T13:28:39+00:00`
- **Manifest Run ID:** `run_20261222T132836Z_9838770c`
- **Config SHA-256:** `9838770c126b25a5b7537d24c411afdc35dcc10ca2ca4e22d7b54ddf5ada47ed`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261222T132836Z_9838770c.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-15T13:24:57.563156+00:00` -> `2026-12-22T13:28:36.652000+00:00`
- **Tổng lệnh Backtest / DB:** `69` BT | `57` DB | `45` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **21** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **16** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **8** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **1** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **35** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=23`, `DB_ONLY=12`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 4 | 0 | 0 | 0 | 1 | **3** |
| `B10` | `BTCUSDc` | 2 | 1 | 0 | 0 | 0 | **1** |
| `B11` | `BTCUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `B2` | `BTCUSDc` | 3 | 1 | 1 | 0 | 0 | **1** |
| `B3` | `BTCUSDc` | 2 | 0 | 1 | 0 | 0 | **1** |
| `B4` | `BTCUSDc` | 2 | 1 | 1 | 0 | 0 | **0** |
| `B5` | `BTCUSDc` | 6 | 4 | 0 | 0 | 0 | **2** |
| `B7` | `BTCUSDc` | 2 | 1 | 0 | 1 | 0 | **0** |
| `B8` | `BTCUSDc` | 1 | 0 | 1 | 0 | 0 | **0** |
| `B9` | `BTCUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `E1` | `EURUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `E2` | `EURUSDc` | 2 | 1 | 1 | 0 | 0 | **0** |
| `E3` | `EURUSDc` | 2 | 0 | 1 | 1 | 0 | **0** |
| `G1` | `GBPUSDc` | 2 | 0 | 1 | 0 | 0 | **1** |
| `J1` | `USDJPYc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `O2` | `USOILc` | 4 | 0 | 2 | 0 | 0 | **2** |
| `T1` | `USTECc` | 4 | 3 | 0 | 1 | 0 | **0** |
| `X1` | `XAUUSDc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `X10` | `XAUUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X2` | `XAUUSDc` | 3 | 0 | 1 | 2 | 0 | **0** |
| `X3` | `XAUUSDc` | 5 | 2 | 1 | 2 | 0 | **0** |
| `X4` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X5` | `XAUUSDc` | 6 | 1 | 1 | 0 | 0 | **4** |
| `X6` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X7` | `XAUUSDc` | 7 | 2 | 1 | 1 | 0 | **3** |
| `X8` | `XAUUSDc` | 3 | 1 | 2 | 0 | 0 | **0** |
| `X9` | `XAUUSDc` | 2 | 0 | 1 | 0 | 0 | **1** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B3` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:18:00+00:00` | `44669.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `O2` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:35:00+00:00` | `75.842` | `TRAIL` | `+0.93R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T06:20:02.781000+00:00` | `44565.1` | `TRAIL` | `+0.60R` | Trade present in data/paper_trading.sqlite3 (position_id=149942347) but missing in backtest manifest. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T09:30:00+00:00` | `43712.8` | `TRAIL` | `+0.95R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T10:45:00+00:00` | `43576` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T12:00:30.053000+00:00` | `3659.74` | `TP` | `+1.40R` | Trade present in data/paper_trading.sqlite3 (position_id=151246448) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T14:45:01.668000+00:00` | `3643.1` | `TRAIL` | `+0.60R` | Trade present in data/paper_trading.sqlite3 (position_id=152143985) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T15:00:06.872000+00:00` | `161.863` | `SL` | `-1.00R` | Trade present in data/jpy_j1_paper_trading.sqlite3 (position_id=3d1f5a0c-d1c0-4cd5-b71d-c591ed733e51) but missing in backtest manifest. |
| `X5` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T16:00:00+00:00` | `3618.38` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:50:01.379000+00:00` | `3682.46` | `BE` | `+0.06R` | Trade present in data/paper_trading.sqlite3 (position_id=155333681) but missing in backtest manifest. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:55:00+00:00` | `3682.36` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X5` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T08:15:00+00:00` | `3672.81` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T09:35:00+00:00` | `3681.07` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `O2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-17T13:00:01.777000+00:00` | `80.139` | `TRAIL` | `+0.74R` | Trade present in data/usoil_o2_paper_trading.sqlite3 (position_id=6b8c757b-1b9e-40d8-817f-88e1058675d3) but missing in backtest manifest. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:00:00+00:00` | `3676.03` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:05:01.198000+00:00` | `3668.89` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=156799806) but missing in backtest manifest. |
| `X5` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:15:00+00:00` | `3669.17` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:05:00+00:00` | `45061.7` | `TRAIL` | `+0.87R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T02:30:01.443000+00:00` | `44619.9` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=159066136) but missing in backtest manifest. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:45:00+00:00` | `44323.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T10:40:00+00:00` | `44317.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `G1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:15:00+00:00` | `1.27864` | `TRAIL` | `+0.93R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T14:20:00+00:00` | `44146.8` | `TRAIL` | `+2.19R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:43:03.499000+00:00` | `3633.35` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=161608268) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:30:01.652000+00:00` | `45840.1` | `SL` | `-1.04R` | Trade present in data/paper_trading.sqlite3 (position_id=162387663) but missing in backtest manifest. |
| `X1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:35:00+00:00` | `3656.47` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:35:00+00:00` | `3656.47` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T19:20:01.512000+00:00` | `3652.09` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=162452157) but missing in backtest manifest. |
| `B2` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-19T00:45:00+00:00` | `46178` | `TRAIL` | `+1.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-19T03:00:00+00:00` | `46727.6` | `TRAIL` | `+0.92R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-20T15:20:00+00:00` | `46373.7` | `TRAIL` | `+0.68R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `E1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T08:00:00+00:00` | `1.06742` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `E1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T17:00:00+00:00` | `1.06943` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T19:00:04.190000+00:00` | `3617.92` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=170345669) but missing in backtest manifest. |
| `X5` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-22T04:15:00+00:00` | `3604` | `OPEN` | `+1.14R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B1` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-15T14:35:00+00:00` | `- vs TRAIL` | `- vs +0.86R` | tick_gap_gt_120s (696.2s) |
| `B2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-16T06:00:04.083000+00:00` | `TRAIL vs TRAIL` | `+0.70R vs +1.63R` | |r_db-r_bt|=0.94R > 0.15R |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T09:05:01.428000+00:00` | `TP vs TRAIL` | `+1.35R vs +1.49R` | exit_outcome_mismatch: db=TP (+1.35R) vs bt=TRAIL (+1.49R) |
| `E3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T10:30:02.167000+00:00` | `TP vs TRAIL` | `+1.41R vs +0.98R` | exit_outcome_mismatch: db=TP (+1.41R) vs bt=TRAIL (+0.98R) |
| `B7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T15:05:02.370000+00:00` | `TRAIL vs BE` | `+0.54R vs +0.04R` | exit_outcome_mismatch: db=TRAIL (+0.54R) vs bt=BE (+0.04R) |
| `O2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-16T17:35:01.731000+00:00` | `TRAIL vs TRAIL` | `+0.37R vs +0.93R` | |r_db-r_bt|=0.56R > 0.15R |
| `X5` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-17T07:30:01.818000+00:00` | `TP vs TP` | `+1.60R vs +1.84R` | |r_db-r_bt|=0.24R > 0.15R |
| `B4` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-17T10:45:03.227000+00:00` | `BE vs BE` | `+0.03R vs +0.04R` | entry_slip=0.32R (-215.87) |
| `B3` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T02:06:02.994000+00:00` | `TRAIL vs TRAIL` | `+0.63R vs +1.04R` | |r_db-r_bt|=0.41R > 0.15R |
| `X8` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T07:45:03.366000+00:00` | `TRAIL vs TRAIL` | `+0.66R vs +1.33R` | |r_db-r_bt|=0.67R > 0.15R |
| `E3` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T09:00:03.689000+00:00` | `TRAIL vs TRAIL` | `+0.70R vs +1.41R` | |r_db-r_bt|=0.71R > 0.15R |
| `E2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T12:30:34.961000+00:00` | `TRAIL vs TRAIL` | `+0.75R vs +1.46R` | |r_db-r_bt|=0.71R > 0.15R |
| `G1` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T14:15:03.738000+00:00` | `TRAIL vs TRAIL` | `+0.61R vs +0.85R` | |r_db-r_bt|=0.24R > 0.15R |
| `X7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T10:15:03.675000+00:00` | `TP vs TRAIL` | `+1.91R vs +1.47R` | exit_outcome_mismatch: db=TP (+1.91R) vs bt=TRAIL (+1.47R) |
| `X3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T10:45:01.635000+00:00` | `TP vs TRAIL` | `+1.58R vs +1.39R` | exit_outcome_mismatch: db=TP (+1.58R) vs bt=TRAIL (+1.39R) |
| `X9` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-21T11:45:01.190000+00:00` | `TRAIL vs TRAIL` | `+0.83R vs +1.83R` | |r_db-r_bt|=1.00R > 0.15R |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T12:05:02.304000+00:00` | `TP vs TRAIL` | `+1.35R vs +1.43R` | exit_outcome_mismatch: db=TP (+1.35R) vs bt=TRAIL (+1.43R) |
| `X3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T16:30:02.732000+00:00` | `TRAIL vs TP` | `+0.55R vs +1.40R` | exit_outcome_mismatch: db=TRAIL (+0.55R) vs bt=TP (+1.40R) |
| `B8` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-22T05:40:00.904000+00:00` | `TRAIL vs TRAIL` | `+0.52R vs +0.87R` | |r_db-r_bt|=0.35R > 0.15R |
| `X8` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-22T07:00:02.609000+00:00` | `TRAIL vs TRAIL` | `+0.55R vs +0.83R` | |r_db-r_bt|=0.29R > 0.15R |
| `T1` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-22T08:45:01.506000+00:00` | `TRAIL vs TP` | `+0.57R vs +1.35R` | exit_outcome_mismatch: db=TRAIL (+0.57R) vs bt=TP (+1.35R) |
| `X7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-22T09:15:01.462000+00:00` | `TRAIL vs TRAIL` | `+0.61R vs +1.48R` | |r_db-r_bt|=0.87R > 0.15R |
| `X2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-22T10:10:00.723000+00:00` | `TRAIL vs TRAIL` | `+0.51R vs +0.80R` | |r_db-r_bt|=0.29R > 0.15R |
| `O2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-22T11:45:05.013000+00:00` | `TP vs TP` | `+0.91R vs +2.65R` | |r_db-r_bt|=1.74R > 0.15R |
| `X3` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-22T12:30:02.394000+00:00` | `TRAIL vs TRAIL` | `+0.50R vs +0.84R` | |r_db-r_bt|=0.34R > 0.15R |

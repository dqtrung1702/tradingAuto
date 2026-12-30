# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-22T14:20:13+00:00`
- **Manifest Run ID:** `run_20261222T135841Z_854d4cb5`
- **Config SHA-256:** `854d4cb547e69430503febda5efc8481d12746cbc43d03111392391e34e6221d`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261222T135841Z_854d4cb5.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-15T13:53:44.392271+00:00` -> `2026-12-22T13:58:41.514000+00:00`
- **Tổng lệnh Backtest / DB:** `62` BT | `57` DB | `45` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **32** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **5** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **8** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **0** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **29** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=17`, `DB_ONLY=12`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `B10` | `BTCUSDc` | 2 | 1 | 0 | 0 | 0 | **1** |
| `B11` | `BTCUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `B2` | `BTCUSDc` | 3 | 2 | 0 | 0 | 0 | **1** |
| `B3` | `BTCUSDc` | 2 | 1 | 0 | 0 | 0 | **1** |
| `B4` | `BTCUSDc` | 2 | 1 | 1 | 0 | 0 | **0** |
| `B5` | `BTCUSDc` | 6 | 4 | 0 | 0 | 0 | **2** |
| `B7` | `BTCUSDc` | 2 | 1 | 0 | 1 | 0 | **0** |
| `B8` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B9` | `BTCUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `E1` | `EURUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `E2` | `EURUSDc` | 2 | 1 | 1 | 0 | 0 | **0** |
| `E3` | `EURUSDc` | 2 | 0 | 1 | 1 | 0 | **0** |
| `G1` | `GBPUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `J1` | `USDJPYc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `O2` | `USOILc` | 4 | 1 | 1 | 0 | 0 | **2** |
| `T1` | `USTECc` | 4 | 3 | 0 | 1 | 0 | **0** |
| `X1` | `XAUUSDc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `X10` | `XAUUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X2` | `XAUUSDc` | 3 | 1 | 0 | 2 | 0 | **0** |
| `X3` | `XAUUSDc` | 5 | 3 | 0 | 2 | 0 | **0** |
| `X4` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X5` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X6` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X7` | `XAUUSDc` | 7 | 3 | 0 | 1 | 0 | **3** |
| `X8` | `XAUUSDc` | 3 | 3 | 0 | 0 | 0 | **0** |
| `X9` | `XAUUSDc` | 2 | 0 | 1 | 0 | 0 | **1** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T14:15:00+00:00` | `45220.5` | `TRAIL` | `+1.01R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B3` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:18:00+00:00` | `44669.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `O2` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T15:35:00+00:00` | `75.842` | `TRAIL` | `+0.93R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T06:20:02.781000+00:00` | `44565.1` | `TRAIL` | `+0.83R` | Trade present in data/paper_trading.sqlite3 (position_id=149942347) but missing in backtest manifest. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T09:30:00+00:00` | `43712.8` | `TRAIL` | `+0.95R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T12:00:30.053000+00:00` | `3659.74` | `TP` | `+2.16R` | Trade present in data/paper_trading.sqlite3 (position_id=151246448) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T14:45:01.668000+00:00` | `3643.1` | `TRAIL` | `+1.49R` | Trade present in data/paper_trading.sqlite3 (position_id=152143985) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T15:00:06.872000+00:00` | `161.863` | `SL` | `-1.00R` | Trade present in data/jpy_j1_paper_trading.sqlite3 (position_id=3d1f5a0c-d1c0-4cd5-b71d-c591ed733e51) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:50:01.379000+00:00` | `3682.46` | `BE` | `+0.06R` | Trade present in data/paper_trading.sqlite3 (position_id=155333681) but missing in backtest manifest. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:55:00+00:00` | `3682.36` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T09:35:00+00:00` | `3681.07` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `O2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-17T13:00:01.777000+00:00` | `80.139` | `TRAIL` | `+1.62R` | Trade present in data/usoil_o2_paper_trading.sqlite3 (position_id=6b8c757b-1b9e-40d8-817f-88e1058675d3) but missing in backtest manifest. |
| `X10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:00:00+00:00` | `3676.03` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:05:01.198000+00:00` | `3668.89` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=156799806) but missing in backtest manifest. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:05:00+00:00` | `45061.7` | `TRAIL` | `+1.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T02:30:01.443000+00:00` | `44619.9` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=159066136) but missing in backtest manifest. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:45:00+00:00` | `44323.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T10:40:00+00:00` | `44317.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T14:20:00+00:00` | `44146.8` | `TRAIL` | `+2.19R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:43:03.499000+00:00` | `3633.35` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=161608268) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:30:01.652000+00:00` | `45840.1` | `SL` | `-1.04R` | Trade present in data/paper_trading.sqlite3 (position_id=162387663) but missing in backtest manifest. |
| `X1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:35:00+00:00` | `3656.47` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:35:00+00:00` | `3656.47` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T19:20:01.512000+00:00` | `3652.09` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=162452157) but missing in backtest manifest. |
| `B2` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-19T00:45:00+00:00` | `46178` | `TRAIL` | `+1.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B10` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-19T03:00:00+00:00` | `46727.6` | `TRAIL` | `+0.92R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B11` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-20T15:20:00+00:00` | `46373.7` | `TRAIL` | `+0.68R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `E1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T09:30:00+00:00` | `1.06894` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T19:00:04.190000+00:00` | `3617.92` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=170345669) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T09:05:01.428000+00:00` | `TP vs TRAIL` | `+1.44R vs +1.49R` | exit_outcome_mismatch: db=TP (+1.44R) vs bt=TRAIL (+1.49R) |
| `E3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T10:30:02.167000+00:00` | `TP vs TRAIL` | `+1.39R vs +0.98R` | exit_outcome_mismatch: db=TP (+1.39R) vs bt=TRAIL (+0.98R) |
| `B7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-16T15:05:02.370000+00:00` | `TRAIL vs BE` | `+0.88R vs +0.04R` | exit_outcome_mismatch: db=TRAIL (+0.88R) vs bt=BE (+0.04R) |
| `O2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-16T17:35:01.731000+00:00` | `TRAIL vs TRAIL` | `+0.61R vs +0.93R` | |r_db-r_bt|=0.32R > 0.15R |
| `B4` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-17T10:45:03.227000+00:00` | `BE vs BE` | `+0.03R vs +0.04R` | entry_slip=0.32R (-215.87) |
| `E3` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T09:00:03.689000+00:00` | `TRAIL vs TRAIL` | `+1.57R vs +1.41R` | |r_db-r_bt|=0.16R > 0.15R |
| `E2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-18T12:30:34.961000+00:00` | `TRAIL vs TRAIL` | `+1.74R vs +1.46R` | |r_db-r_bt|=0.28R > 0.15R |
| `X7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T10:15:03.675000+00:00` | `TP vs TRAIL` | `+1.91R vs +1.47R` | exit_outcome_mismatch: db=TP (+1.91R) vs bt=TRAIL (+1.47R) |
| `X3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T10:45:01.635000+00:00` | `TP vs TRAIL` | `+1.58R vs +1.39R` | exit_outcome_mismatch: db=TP (+1.58R) vs bt=TRAIL (+1.39R) |
| `X9` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-21T11:45:01.190000+00:00` | `TRAIL vs TRAIL` | `+1.66R vs +1.83R` | |r_db-r_bt|=0.17R > 0.15R |
| `X2` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T12:05:02.304000+00:00` | `TP vs TRAIL` | `+1.35R vs +1.43R` | exit_outcome_mismatch: db=TP (+1.35R) vs bt=TRAIL (+1.43R) |
| `X3` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T16:30:02.732000+00:00` | `TRAIL vs TP` | `+0.89R vs +1.40R` | exit_outcome_mismatch: db=TRAIL (+0.89R) vs bt=TP (+1.40R) |
| `T1` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-22T08:45:01.506000+00:00` | `TRAIL vs TP` | `+0.94R vs +1.35R` | exit_outcome_mismatch: db=TRAIL (+0.94R) vs bt=TP (+1.35R) |

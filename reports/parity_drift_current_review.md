# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-17T12:05:18+00:00`
- **Manifest Run ID:** `run_20261213T010533Z_176710b5`
- **Config SHA-256:** `176710b55461951514066b77e93325d154ac63cb44ad5fc7de9412c3823a728d`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\data\backtest_runs\run_20261213T010533Z_176710b5.json`
- **Cửa sổ đối chiếu (UTC):** `2025-12-31T17:00:00+00:00` -> `2026-12-13T01:05:33.438000+00:00`
- **Tổng lệnh Backtest / DB:** `155` BT | `54` DB | `1` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **1** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **0** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **0** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **207** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=154`, `DB_ONLY=53`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 157 | 1 | 0 | 0 | 0 | **156** |
| `B2` | `BTCUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `B3` | `BTCUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `B4` | `BTCUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `B5` | `BTCUSDc` | 6 | 0 | 0 | 0 | 0 | **6** |
| `B6` | `BTCUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `B7` | `BTCUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `E1` | `EURUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `E2` | `EURUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `E3` | `EURUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `G1` | `GBPUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `G2` | `GBPUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `J1` | `USDJPYc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `O1` | `USOILc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X1` | `XAUUSDc` | 6 | 0 | 0 | 0 | 0 | **6** |
| `X2` | `XAUUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `X5` | `XAUUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `X6` | `XAUUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X7` | `XAUUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X8` | `XAUUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2025-12-31T20:00:00+00:00` | `87388.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-02T13:20:00+00:00` | `89553.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-03T08:30:00+00:00` | `89714.3` | `TP` | `+1.58R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-08T05:45:00+00:00` | `90784.2` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-09T12:20:00+00:00` | `90188.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-09T14:10:00+00:00` | `90242.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-11T16:35:00+00:00` | `91072.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-13T16:00:00+00:00` | `93416.2` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-16T20:10:00+00:00` | `94662.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-17T10:35:00+00:00` | `95164.3` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-21T06:35:00+00:00` | `89650.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-22T02:55:00+00:00` | `89786.3` | `TRAIL` | `+1.62R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-26T03:55:00+00:00` | `87021.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-28T06:00:00+00:00` | `88979.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-01-28T16:30:00+00:00` | `89640.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-01-30T15:30:00+00:00` | `82499` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-03T05:20:00+00:00` | `78249.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-03T09:25:00+00:00` | `77993.3` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-03T16:25:00+00:00` | `76661` | `TRAIL` | `+1.42R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-04T02:30:00+00:00` | `76089.5` | `TRAIL` | `+0.87R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-05T15:00:00+00:00` | `69282.1` | `TRAIL` | `+0.86R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-05T20:15:00+00:00` | `64906.6` | `TRAIL` | `+1.48R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-07T14:40:00+00:00` | `68504.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-11T20:30:00+00:00` | `67155.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-13T05:10:00+00:00` | `66220.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-02-14T14:55:00+00:00` | `69750.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-17T17:15:00+00:00` | `67213.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-19T02:40:00+00:00` | `66658.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-19T08:25:00+00:00` | `66915.2` | `TRAIL` | `+1.67R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-19T19:40:00+00:00` | `66713` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-20T17:15:00+00:00` | `67032.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-02-21T17:45:00+00:00` | `68421.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-23T12:35:00+00:00` | `65943.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-23T14:35:00+00:00` | `65918.2` | `TRAIL` | `+0.87R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-23T17:15:00+00:00` | `65070.6` | `TRAIL` | `+0.90R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-24T18:15:00+00:00` | `63978.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-27T16:45:00+00:00` | `65727.4` | `TRAIL` | `+0.49R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-02-28T14:55:00+00:00` | `64427.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-02T02:10:00+00:00` | `66177.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-09T19:25:00+00:00` | `69028.8` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-10T13:10:00+00:00` | `70748.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-11T16:35:00+00:00` | `70724.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-13T20:20:00+00:00` | `71457.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-16T01:55:00+00:00` | `72834.1` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-16T10:05:00+00:00` | `73414.4` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-17T07:15:00+00:00` | `74332.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-18T18:55:00+00:00` | `71088.6` | `TRAIL` | `+0.88R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-20T02:35:00+00:00` | `70070` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-21T01:45:00+00:00` | `70497` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-23T09:35:00+00:00` | `68006` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-03-27T16:05:00+00:00` | `65897.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-03-30T15:00:00+00:00` | `67751.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-01T19:30:00+00:00` | `68255.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-06T02:15:00+00:00` | `69107.8` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-06T16:15:00+00:00` | `70073.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-06T20:30:00+00:00` | `69962.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-08T12:15:00+00:00` | `71854.2` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-08T19:40:00+00:00` | `71328.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-04-12T20:00:00+00:00` | `71107.7` | `BE` | `+0.05R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-04-13T02:15:00+00:00` | `71023.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-16T02:30:00+00:00` | `74909.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-22T14:15:00+00:00` | `79101.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-23T06:10:00+00:00` | `78257.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-23T20:40:00+00:00` | `78003.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-04-26T13:35:00+00:00` | `77980.2` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-04-28T01:35:00+00:00` | `77103.9` | `TRAIL` | `+1.72R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-04-30T02:30:00+00:00` | `76095.4` | `TRAIL` | `+1.07R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-05-05T15:15:00+00:00` | `81572` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-05-06T20:05:00+00:00` | `81620.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-05-11T15:30:00+00:00` | `81317.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-16T13:15:00+00:00` | `77867.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-18T13:30:00+00:00` | `77234.9` | `TP` | `+1.44R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-18T18:20:00+00:00` | `76277.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-19T16:10:00+00:00` | `76336.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-05-21T07:50:00+00:00` | `77723.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-05-26T14:25:00+00:00` | `77715.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-27T16:20:00+00:00` | `74964` | `TRAIL` | `+1.01R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-28T08:25:00+00:00` | `73174.3` | `TRAIL` | `+1.07R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-05-29T10:45:00+00:00` | `73504.5` | `TRAIL` | `+1.09R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-02T04:10:00+00:00` | `70677.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-03T01:40:00+00:00` | `66538.9` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-03T08:40:00+00:00` | `66879.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-03T12:15:00+00:00` | `66880.5` | `TRAIL` | `+0.99R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-04T05:10:00+00:00` | `63751.8` | `TRAIL` | `+0.87R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-05T05:45:00+00:00` | `62822.3` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-09T18:45:00+00:00` | `61540.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-06-13T18:30:00+00:00` | `64168.5` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-06-18T14:15:00+00:00` | `63702.5` | `TRAIL` | `+1.40R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-06-23T00:45:00+00:00` | `64038.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-03T09:50:00+00:00` | `61682.8` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-03T15:10:00+00:00` | `62270.9` | `TRAIL` | `+0.86R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-06T01:10:00+00:00` | `63794.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-06T07:45:00+00:00` | `63047.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-07T09:15:00+00:00` | `63195.2` | `TRAIL` | `+1.11R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-08T12:35:00+00:00` | `62107.8` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-08T20:55:00+00:00` | `62067.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-13T02:00:00+00:00` | `63365.8` | `TRAIL` | `+0.85R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-13T10:25:00+00:00` | `63021.8` | `TRAIL` | `+1.08R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-15T03:10:00+00:00` | `64584.1` | `TRAIL` | `+1.09R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-15T20:20:00+00:00` | `64984.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-19T04:40:00+00:00` | `64736.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-20T20:15:00+00:00` | `65183.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-28T04:35:00+00:00` | `63170.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-07-30T05:00:00+00:00` | `63936.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-07-30T16:15:00+00:00` | `64871.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-08-01T17:30:00+00:00` | `62772.7` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-04T01:45:00+00:00` | `63764.3` | `TRAIL` | `+1.02R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-05T01:40:00+00:00` | `64220.7` | `TRAIL` | `+1.13R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-07T19:20:00+00:00` | `64847.3` | `BE` | `+0.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-08-12T17:25:00+00:00` | `63359.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-08-14T17:55:00+00:00` | `62995.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-17T14:50:00+00:00` | `63686.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-21T04:35:00+00:00` | `74940.3` | `TP` | `+1.70R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-22T02:30:00+00:00` | `78369.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-02T15:10:00+00:00` | `76798.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-10T01:35:00+00:00` | `78018.5` | `TP` | `+1.50R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-10T16:10:00+00:00` | `76885.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-10T18:10:00+00:00` | `76972.1` | `TP` | `+1.56R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-13T06:40:00+00:00` | `77249.2` | `TRAIL` | `+1.06R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-15T06:05:00+00:00` | `77702.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-19T07:15:00+00:00` | `81141.2` | `TRAIL` | `+1.04R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-26T10:05:00+00:00` | `84073.8` | `TRAIL` | `+1.05R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-27T17:35:00+00:00` | `84486.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-28T14:30:00+00:00` | `83219` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-28T19:10:00+00:00` | `83648.8` | `TRAIL` | `+1.13R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-02T08:05:00+00:00` | `86264` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-03T15:15:00+00:00` | `84862.4` | `TRAIL` | `+1.65R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-05T01:15:00+00:00` | `86732.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-07T07:55:00+00:00` | `84111` | `TRAIL` | `+1.64R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-08T15:05:00+00:00` | `82432.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-18T14:30:00+00:00` | `81169.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-19T12:15:00+00:00` | `82426.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-24T08:45:00+00:00` | `80536.5` | `TP` | `+1.97R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-26T11:00:00+00:00` | `80242.9` | `TP` | `+1.60R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-30T16:50:00+00:00` | `77148.6` | `TRAIL` | `+0.89R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-02T16:00:00+00:00` | `77404.7` | `TRAIL` | `+0.85R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-03T05:30:00+00:00` | `76585.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-07T18:30:00+00:00` | `75697.6` | `TP` | `+1.98R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-09T01:30:00+00:00` | `74664` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-12T18:45:00+00:00` | `71728.1` | `TRAIL` | `+1.63R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-13T14:50:00+00:00` | `68885.1` | `TRAIL` | `+0.85R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-14T18:50:00+00:00` | `65525.5` | `TRAIL` | `+1.39R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-15T00:30:00+00:00` | `63715` | `TRAIL` | `+0.89R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-15T05:55:00+00:00` | `64608.1` | `TRAIL` | `+0.88R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-15T11:10:00+00:00` | `65251.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-18T01:05:00+00:00` | `64537.8` | `TRAIL` | `+1.78R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-20T04:05:00+00:00` | `61846.6` | `TP` | `+2.56R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-22T05:05:00+00:00` | `59024.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-24T08:10:00+00:00` | `60202.3` | `TRAIL` | `+0.88R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-24T15:20:00+00:00` | `59566.1` | `TRAIL` | `+1.38R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-28T13:20:00+00:00` | `59107.3` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T05:30:01.138000+00:00` | `60414.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=86986523) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T09:00:01.137000+00:00` | `3648.17` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=87810749) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T10:15:01.938000+00:00` | `1.30845` | `TRAIL` | `+0.65R` | Trade present in data/paper_trading.sqlite3 (position_id=88051597) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T14:33:00.976000+00:00` | `3630.22` | `MANUAL` | `+0.00R` | Trade present in data/paper_trading.sqlite3 (position_id=89028705) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-02T16:59:39.809000+00:00` | `1.30037` | `TRAIL` | `+0.59R` | Trade present in data/paper_trading.sqlite3 (position_id=94419377) but missing in backtest manifest. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-02T19:15:01.396000+00:00` | `59642.6` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=94687798) but missing in backtest manifest. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-03T03:55:00+00:00` | `59186.2` | `TP` | `+2.85R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X8` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-03T12:35:37.608000+00:00` | `3748.24` | `BE` | `+0.01R` | Trade present in data/paper_trading.sqlite3 (position_id=98709403) but missing in backtest manifest. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-03T17:25:00+00:00` | `53537.7` | `TP` | `+1.30R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-04T07:30:02.615000+00:00` | `3641.07` | `MANUAL` | `+0.53R` | Trade present in data/paper_trading.sqlite3 (position_id=102599329) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-04T12:15:01.662000+00:00` | `3650.85` | `MANUAL` | `+1.17R` | Trade present in data/paper_trading.sqlite3 (position_id=103418164) but missing in backtest manifest. |
| `B1` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-04T14:40:00+00:00` | `51395.6` | `TRAIL` | `+1.34R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T09:30:00.887000+00:00` | `44518.9` | `TP` | `+1.71R` | Trade present in data/paper_trading.sqlite3 (position_id=106503130) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T16:00:10.793000+00:00` | `42189.6` | `SL` | `-1.00R` | Trade present in data/btc_b2_paper_trading.sqlite3 (position_id=ccfe17ed-4632-4165-b834-873d486ff1b9) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T18:45:02.701000+00:00` | `43388.8` | `SL` | `-1.00R` | Trade present in data/btc_b2_paper_trading.sqlite3 (position_id=7694abd3-f99a-401e-924d-bcc27d221fe0) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-06T01:00:01.379000+00:00` | `43081.6` | `SL` | `-1.03R` | Trade present in data/paper_trading.sqlite3 (position_id=108207656) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T03:15:02.443000+00:00` | `46969.1` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=111294240) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T05:48:00.613000+00:00` | `3758.12` | `TRAIL` | `+1.63R` | Trade present in data/paper_trading.sqlite3 (position_id=111833302) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T06:15:01.054000+00:00` | `3771.38` | `MANUAL` | `+0.89R` | Trade present in data/paper_trading.sqlite3 (position_id=111967957) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T06:15:01.897000+00:00` | `48135.7` | `SL` | `-1.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=9f09ca23-b5c2-42f7-b24f-2b5ecb9ffd75) but missing in backtest manifest. |
| `B3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T12:09:01.567000+00:00` | `47323.1` | `TRAIL` | `+0.86R` | Trade present in data/paper_trading.sqlite3 (position_id=113328060) but missing in backtest manifest. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T13:45:01.342000+00:00` | `3761.91` | `TP` | `+1.19R` | Trade present in data/paper_trading.sqlite3 (position_id=113754260) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T13:48:02.192000+00:00` | `3766.22` | `TRAIL` | `+0.66R` | Trade present in data/paper_trading.sqlite3 (position_id=113768445) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T16:00:02.873000+00:00` | `160.345` | `MANUAL` | `+1.08R` | Trade present in data/paper_trading.sqlite3 (position_id=114548729) but missing in backtest manifest. |
| `B3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T13:12:01.764000+00:00` | `47480.4` | `TRAIL` | `+0.88R` | Trade present in data/paper_trading.sqlite3 (position_id=118207149) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T13:30:01.312000+00:00` | `3759.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=118291547) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T14:10:02.339000+00:00` | `160.683` | `MANUAL` | `+0.39R` | Trade present in data/paper_trading.sqlite3 (position_id=118510290) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T14:20:01.206000+00:00` | `81.02` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=118553035) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T15:06:19.320000+00:00` | `3786.89` | `TRAIL` | `+2.00R` | Trade present in data/paper_trading.sqlite3 (position_id=118922214) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T16:00:11.871000+00:00` | `1.30114` | `TP` | `+1.17R` | Trade present in data/gbp_g1_paper_trading.sqlite3 (position_id=b2f13db5-9f20-4daa-8150-4a466bba9fc8) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T16:48:06.149000+00:00` | `3768.5` | `MANUAL` | `-0.04R` | Trade present in data/paper_trading.sqlite3 (position_id=119337515) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T19:30:01.540000+00:00` | `81.727` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=119662491) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T02:15:03.870000+00:00` | `160.982` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=120527714) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T04:18:01.443000+00:00` | `3782.07` | `TRAIL` | `+1.27R` | Trade present in data/paper_trading.sqlite3 (position_id=121027571) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T09:30:04.354000+00:00` | `48288.1` | `SL` | `-1.05R` | Trade present in data/paper_trading.sqlite3 (position_id=122089559) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T12:00:00.133000+00:00` | `1.30354` | `TRAIL` | `+0.53R` | Trade present in data/gbp_g2_paper_trading.sqlite3 (position_id=4d902622-a16f-4a64-9574-cb7df1e85e59) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T12:09:01.541000+00:00` | `3773.39` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=122533511) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T14:53:41.533000+00:00` | `3794.61` | `TRAIL` | `+0.29R` | Trade present in data/xau_x2_paper_trading.sqlite3 (position_id=1390b39d-c4f6-4306-872a-edde15dfa7b4) but missing in backtest manifest. |
| `B6` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T17:15:02.564000+00:00` | `50913.4` | `SL` | `-1.34R` | Trade present in data/btc_b6_paper_trading.sqlite3 (position_id=b3fd1a4e-0968-442c-bc73-13f5ecd034c1) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T02:40:16.894000+00:00` | `49015.9` | `TRAIL` | `+1.25R` | Trade present in data/btc_b7_paper_trading.sqlite3 (position_id=82ba5887-29e0-423b-8997-f19c5eab4dee) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T04:15:02.047000+00:00` | `48903.1` | `SL` | `-1.00R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=97c9ef0e-60d7-45bf-bb67-374992407b80) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T05:30:04.854000+00:00` | `48580.4` | `TRAIL` | `+0.31R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=07a84610-5ec6-4e16-ae63-6d04981789da) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T08:00:02.627000+00:00` | `1.30248` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=127240976) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T15:19:02.701000+00:00` | `47745.6` | `SL` | `-1.02R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=d2fd734d-fef4-4690-b0b7-90d6b5d19682) but missing in backtest manifest. |
| `E1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T15:34:05.517000+00:00` | `1.07948` | `SL` | `-1.01R` | Trade present in data/eur_e1_paper_trading.sqlite3 (position_id=9e8c04b3-3324-4d68-bb7f-55c57929e07d) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T16:03:34.612000+00:00` | `47229.8` | `SL` | `-0.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=281e078f-6cfe-4815-b1ee-900128971f6f) but missing in backtest manifest. |
| `E2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T16:03:37.552000+00:00` | `1.07914` | `BE` | `+0.00R` | Trade present in data/eur_e2_paper_trading.sqlite3 (position_id=0f4a2ea3-2378-4c65-b3a0-086b69360c1a) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T17:32:08.397000+00:00` | `3719.3` | `TRAIL` | `+1.36R` | Trade present in data/paper_trading.sqlite3 (position_id=130520845) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T19:46:03.291000+00:00` | `1.29102` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=130899976) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T06:15:02.306000+00:00` | `3650.46` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=132666441) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T08:20:11.059000+00:00` | `46284.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=133286644) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-11T13:05:01.289000+00:00` | `77.604` | `SL` | `-1.01R` | Trade present in data/usoil_o1_paper_trading.sqlite3 (position_id=c088a050-729b-47d0-b5af-a6ce1b2f6610) but missing in backtest manifest. |
| `E3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T18:00:03.083000+00:00` | `1.07734` | `TRAIL` | `+0.22R` | Trade present in data/eur_e3_paper_trading.sqlite3 (position_id=59cd0073-63ef-455a-b0fb-58fe60576120) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-12T07:30:00.784000+00:00` | `47602.3` | `SL` | `-1.00R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=cef856d2-6a66-478c-9d81-4d4f09c140fd) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-12T13:30:00.997000+00:00` | `47866.4` | `SL` | `-1.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=84ea5dbe-2238-4457-9cc1-8d3bf0c34c02) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-12T15:30:03.130000+00:00` | `48189.6` | `TRAIL` | `+0.36R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=cca4e3c0-3bec-41f8-a25e-6f1fb59b6043) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

_Không phát sinh trượt giá, lệch vòng đời hay chặn cổng dữ liệu._

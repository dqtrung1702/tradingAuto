# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-28T19:32:39+00:00`
- **Manifest Run ID:** `run_20261228T193236Z_f7364c51`
- **Config SHA-256:** `f7364c51ca9b7955707ec03ccb9b7aa338270c0175413997a7501f4fa1f89d8b`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261228T193236Z_f7364c51.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-21T19:28:44.139525+00:00` -> `2026-12-28T19:32:36.520000+00:00`
- **Tổng lệnh Backtest / DB:** `54` BT | `48` DB | `45` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **32** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **7** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **6** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **11** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **1** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=1`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 2 | 0 | 2 | 0 | 0 | **0** |
| `B10` | `BTCUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `B11` | `BTCUSDc` | 5 | 3 | 0 | 0 | 2 | **0** |
| `B12` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B2` | `BTCUSDc` | 8 | 3 | 2 | 1 | 2 | **0** |
| `B3` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `B4` | `BTCUSDc` | 4 | 1 | 1 | 2 | 0 | **0** |
| `B5` | `BTCUSDc` | 3 | 2 | 0 | 0 | 1 | **0** |
| `B6` | `BTCUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `B7` | `BTCUSDc` | 4 | 0 | 1 | 0 | 3 | **0** |
| `B8` | `BTCUSDc` | 3 | 2 | 1 | 0 | 0 | **0** |
| `B9` | `BTCUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `E3` | `EURUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `G1` | `GBPUSDc` | 3 | 3 | 0 | 0 | 0 | **0** |
| `O1` | `USOILc` | 1 | 0 | 0 | 1 | 0 | **0** |
| `O2` | `USOILc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `O3` | `USOILc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `T1` | `USTECc` | 3 | 2 | 0 | 1 | 0 | **0** |
| `X10` | `XAUUSDc` | 2 | 0 | 0 | 1 | 1 | **0** |
| `X11` | `XAUUSDc` | 1 | 0 | 0 | 0 | 1 | **0** |
| `X2` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X3` | `XAUUSDc` | 2 | 1 | 0 | 0 | 1 | **0** |
| `X5` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |
| `X7` | `XAUUSDc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X8` | `XAUUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B10` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-22T05:00:03.734000+00:00` | `45568.5` | `TP` | `+1.41R` | Trade present in data/btc_b10_paper_trading.sqlite3 (position_id=3705206b-7bde-4f1d-b962-27b54b715c20) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B11` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-22T01:03:00+00:00` | `- vs SL` | `- vs -1.02R` | timeframe_migrated_after_signal (live_journal proved trigger_tf=5min vs manifest=3min at 2026-12-22T01:05:07.194100+00:00); config_migrated_after_signal (config_ledger displacement_mult 6ea02f34d5e6ffb8->94d8a619df86eb82 at 2026-12-27T10:48:25.001571+00:00) |
| `B8` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-22T05:40:00.904000+00:00` | `TRAIL vs TRAIL` | `+0.86R vs +1.43R` | entry_slip=0.23R (+76.91); |r_db-r_bt|=0.56R > 0.15R |
| `T1` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-22T08:45:01.506000+00:00` | `TRAIL vs TP` | `+0.94R vs +1.35R` | exit_outcome_mismatch: db=TRAIL (+0.94R) vs bt=TP (+1.35R) |
| `X10` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-22T09:30:00+00:00` | `- vs TRAIL` | `- vs +1.82R` | config_migrated_after_signal (config_ledger tp_mode a3477969365e29bb->7202a0ea2d8c8ce2 at 2026-12-28T07:55:55.208391+00:00) |
| `B11` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-22T09:36:00+00:00` | `- vs TRAIL` | `- vs +1.04R` | timeframe_migrated_after_signal (live_journal proved trigger_tf=5min vs manifest=3min at 2026-12-22T01:05:07.194100+00:00); config_migrated_after_signal (config_ledger displacement_mult 6ea02f34d5e6ffb8->94d8a619df86eb82 at 2026-12-27T10:48:25.001571+00:00) |
| `B2` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-23T09:15:05.970000+00:00` | `SL vs -` | `-1.21R vs -` | Trade in data/paper_trading.sqlite3 (position_id=177121842) opened before config/timeframe migration: timeframe_migrated_after_signal (param_changes trigger_tf:45min->15min at 2026-12-25T07:32:29.193055+00:00) |
| `B4` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-23T14:30:10.379000+00:00` | `BE vs TRAIL` | `+0.05R vs +0.80R` | exit_outcome_mismatch: db=BE (+0.05R) vs bt=TRAIL (+0.80R) |
| `X3` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-24T07:30:00+00:00` | `- vs SL` | `- vs -1.00R` | tick_gap_gt_120s (26258.7s) |
| `B7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-24T08:55:00+00:00` | `- vs TRAIL` | `- vs +0.99R` | config_migrated_after_signal (config_ledger buffer_atr_mult fa16a5088048a5c1->f42b5590c3374e88 at 2026-12-28T00:57:12.160683+00:00); tick_gap_gt_120s (26259.0s) |
| `X11` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-24T15:05:00+00:00` | `- vs SL` | `- vs -1.00R` | config_migrated_after_signal (config_ledger tp_mode 215f1d3b27354d66->4cc9a6ae83962297 at 2026-12-28T07:55:56.987589+00:00) |
| `B5` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-24T16:30:00+00:00` | `- vs TP` | `- vs +1.60R` | timeframe_migrated_after_signal (param_changes trigger_tf:20min->15min at 2026-12-25T07:32:39.433193+00:00) |
| `B2` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-25T03:45:00+00:00` | `- vs TRAIL` | `- vs +0.81R` | timeframe_migrated_after_signal (param_changes trigger_tf:45min->15min at 2026-12-25T07:32:29.193055+00:00); config_migrated_after_signal (config_ledger min_opposing_htf_ob_room_r 835420e5db9d5427->80bc2c1df15f41c1 at 2026-12-25T16:31:29.525732+00:00) |
| `B7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-25T05:45:00+00:00` | `- vs TRAIL` | `- vs +1.52R` | config_migrated_after_signal (config_ledger buffer_atr_mult fa16a5088048a5c1->f42b5590c3374e88 at 2026-12-28T00:57:12.160683+00:00) |
| `B2` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-25T08:00:01.685000+00:00` | `SL vs TRAIL` | `-0.01R vs +1.01R` | exit_outcome_mismatch: db=SL (-0.01R) vs bt=TRAIL (+1.01R) |
| `B7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-12-25T10:15:01.624000+00:00` | `SL vs -` | `-1.00R vs -` | Trade in data/paper_trading.sqlite3 (position_id=184045241) opened before config/timeframe migration: config_migrated_after_signal (config_ledger buffer_atr_mult fa16a5088048a5c1->f42b5590c3374e88 at 2026-12-28T00:57:12.160683+00:00) |
| `B1` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-25T17:00:01.857000+00:00` | `TRAIL vs TRAIL` | `+0.90R vs +1.08R` | |r_db-r_bt|=0.18R > 0.15R |
| `B4` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-26T10:00:01.047000+00:00` | `SL vs SL` | `-1.05R vs -1.21R` | |r_db-r_bt|=0.16R > 0.15R |
| `B2` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-27T14:15:33.356000+00:00` | `SL vs SL` | `-1.01R vs -1.20R` | |r_db-r_bt|=0.19R > 0.15R |
| `B1` | `EXECUTION_COST_DRIFT` | `BUY` | `2026-12-27T14:40:28.410000+00:00` | `SL vs SL` | `-1.04R vs -1.29R` | |r_db-r_bt|=0.25R > 0.15R |
| `B4` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-28T02:00:02.533000+00:00` | `BE vs TRAIL` | `+0.03R vs +1.02R` | exit_outcome_mismatch: db=BE (+0.03R) vs bt=TRAIL (+1.02R) |
| `B7` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-28T07:40:03.061000+00:00` | `SL vs SL` | `-1.54R vs -1.16R` | |r_db-r_bt|=0.38R > 0.15R |
| `B2` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-28T10:45:01.695000+00:00` | `SL vs SL` | `-1.01R vs -1.27R` | |r_db-r_bt|=0.26R > 0.15R |
| `X10` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-28T14:27:01.210000+00:00` | `MANUAL vs OPEN` | `+0.29R vs +0.53R` | exit_outcome_mismatch: db=MANUAL (+0.29R) vs bt=OPEN (+0.53R) |
| `O1` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-28T18:45:04.656000+00:00` | `MANUAL vs OPEN` | `-0.19R vs -0.51R` | exit_outcome_mismatch: db=MANUAL (-0.19R) vs bt=OPEN (-0.51R) |

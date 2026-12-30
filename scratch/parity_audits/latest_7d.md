# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-19T10:56:58+00:00`
- **Manifest Run ID:** `run_20261219T105657Z_b45e9bdf`
- **Config SHA-256:** `b45e9bdfd4c46e925f8ff5b8108dc8befd3e70f463a1d870655654f829069339`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\parity_audits\run_20261219T105657Z_b45e9bdf.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-12T10:56:46.786319+00:00` -> `2026-12-19T10:56:57.561000+00:00`
- **Tổng lệnh Backtest / DB:** `12` BT | `18` DB | `12` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **9** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **1** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **2** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **0** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **6** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=6`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B4` | `BTCUSDc` | 3 | 2 | 0 | 0 | 0 | **1** |
| `B5` | `BTCUSDc` | 8 | 4 | 1 | 2 | 0 | **1** |
| `T1` | `USTECc` | 2 | 2 | 0 | 0 | 0 | **0** |
| `X1` | `XAUUSDc` | 5 | 1 | 0 | 0 | 0 | **4** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-14T08:30:04.067000+00:00` | `47060.9` | `TRAIL` | `+1.23R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=8aa1c12d-8bb2-4123-9c96-dd1ef8195a82) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-14T11:45:04.839000+00:00` | `46809.2` | `SL` | `-1.01R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=1d0cfa3e-0af9-40b8-bce1-fae4894dcd21) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T08:20:00.671000+00:00` | `3701.04` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=145140661) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:50:01.379000+00:00` | `3682.46` | `BE` | `+0.06R` | Trade present in data/paper_trading.sqlite3 (position_id=155333681) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:05:01.198000+00:00` | `3668.89` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=156799806) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:43:03.499000+00:00` | `3633.35` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=161608268) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B5` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-12T15:30:03.130000+00:00` | `TRAIL vs TP` | `+0.36R vs +1.67R` | exit_outcome_mismatch: db=TRAIL (+0.36R) vs bt=TP (+1.67R) |
| `B5` | `EXECUTION_COST_DRIFT` | `SELL` | `2026-12-13T07:48:01.514000+00:00` | `TRAIL vs TRAIL` | `+0.92R vs +1.68R` | |r_db-r_bt|=0.76R > 0.15R |
| `B5` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-13T16:45:01.321000+00:00` | `SL vs BE` | `-0.00R vs +0.06R` | exit_outcome_mismatch: db=SL (-0.00R) vs bt=BE (+0.06R) |

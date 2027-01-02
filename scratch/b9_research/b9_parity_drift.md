# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-22T21:36:13+00:00`
- **Manifest Run ID:** `run_20261222T213535Z_e730fe5c`
- **Config SHA-256:** `e730fe5cb803bc04b3885e69a4c906ba0e6ed516dee954771a53ff44f33edf32`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\scratch\b9_research\baseline_full\run_20261222T213535Z_e730fe5c.json`
- **Cửa sổ đối chiếu (UTC):** `2026-08-15T00:00:00+00:00` -> `2026-12-22T21:35:35.560000+00:00`
- **Tổng lệnh Backtest / DB:** `52` BT | `0` DB | `0` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **0** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **0** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **1** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **51** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=51`, `DB_ONLY=0`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B9` | `BTCUSDc` | 52 | 0 | 0 | 0 | 1 | **51** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-17T07:00:00+00:00` | `63609.2` | `TRAIL` | `+1.59R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-30T16:15:00+00:00` | `79107.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-08-31T18:45:00+00:00` | `79175.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-01T05:30:00+00:00` | `78960.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-05T16:00:00+00:00` | `79804.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-08T05:00:00+00:00` | `78654.3` | `TRAIL` | `+1.03R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-13T11:15:00+00:00` | `76498.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-14T10:00:00+00:00` | `78128.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-14T18:30:00+00:00` | `79142.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-18T07:30:00+00:00` | `77735.6` | `TP` | `+1.50R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-21T08:15:00+00:00` | `81873.3` | `TRAIL` | `+1.88R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-23T01:15:00+00:00` | `86731.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-09-27T10:00:00+00:00` | `84925.9` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-09-28T05:30:00+00:00` | `83048` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-02T02:15:00+00:00` | `85052.6` | `TRAIL` | `+2.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-03T17:45:00+00:00` | `84970.4` | `TRAIL` | `+1.58R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-07T09:30:00+00:00` | `83821.5` | `TRAIL` | `+1.04R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-08T02:00:00+00:00` | `83057.6` | `TRAIL` | `+1.08R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-08T11:15:00+00:00` | `82415.2` | `BE` | `+0.04R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-08T15:30:00+00:00` | `81272.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-12T00:30:00+00:00` | `83760.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-16T10:15:00+00:00` | `81816.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-21T13:15:00+00:00` | `83736.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-21T14:45:00+00:00` | `84103.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-24T08:45:00+00:00` | `80540.1` | `TRAIL` | `+1.02R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-10-28T03:45:00+00:00` | `81079.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-10-30T09:15:00+00:00` | `77667.4` | `TRAIL` | `+0.96R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-02T16:00:00+00:00` | `77383.5` | `BE` | `+0.03R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-07T16:00:00+00:00` | `75655.8` | `TP` | `+1.93R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-09T05:45:00+00:00` | `74263` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-10T09:15:00+00:00` | `74243.9` | `TRAIL` | `+0.99R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-10T13:45:00+00:00` | `73784.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-13T00:45:00+00:00` | `70878` | `TRAIL` | `+1.85R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-14T13:15:00+00:00` | `66741.1` | `TRAIL` | `+1.89R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-15T07:45:00+00:00` | `63854.2` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-16T06:00:00+00:00` | `64395.5` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-17T02:30:00+00:00` | `64333.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-20T15:15:00+00:00` | `60859.4` | `TRAIL` | `+1.96R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-22T02:30:00+00:00` | `59718.8` | `TRAIL` | `+1.04R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-22T05:15:00+00:00` | `58849.7` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-24T09:15:00+00:00` | `59781.6` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-25T07:45:00+00:00` | `58715.8` | `TRAIL` | `+1.50R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-30T20:30:00+00:00` | `57796.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-03T04:45:00+00:00` | `58799.9` | `TRAIL` | `+1.53R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-04T16:45:00+00:00` | `50558.2` | `TRAIL` | `+1.37R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T13:00:00+00:00` | `41268` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T02:45:00+00:00` | `47074.1` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T10:30:00+00:00` | `48677.4` | `TRAIL` | `+1.56R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T05:45:00+00:00` | `44335.4` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T09:30:00+00:00` | `43712.8` | `TRAIL` | `+0.95R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B9` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:45:00+00:00` | `44323.8` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `B9` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-12-04T20:15:00+00:00` | `- vs TRAIL` | `- vs +1.68R` | tick_gap_gt_120s (218.0s) |

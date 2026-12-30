# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`ALERT`)

- **Thời điểm kiểm toán (UTC):** `2026-12-22T20:48:13+00:00`
- **Manifest Run ID:** `run_20261222T012310Z_a8b3fb04`
- **Config SHA-256:** `a8b3fb0464a833249246c221fe8414293d60c63821bddd8a90b650c14dc9e221`
- **Manifest Path:** `C:\Users\trung\Desktop\tradingAuto\data\backtest_runs\run_20261222T012310Z_a8b3fb04.json`
- **Cửa sổ đối chiếu (UTC):** `2026-11-07T01:23:05.501743+00:00` -> `2026-12-22T01:23:10.667000+00:00`
- **Tổng lệnh Backtest / DB:** `24` BT | `112` DB | `5` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **2** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **3** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **12** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **114** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=7`, `DB_ONLY=107`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B1` | `BTCUSDc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `B2` | `BTCUSDc` | 6 | 0 | 0 | 0 | 0 | **6** |
| `B3` | `BTCUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `B4` | `BTCUSDc` | 6 | 0 | 0 | 0 | 0 | **6** |
| `B5` | `BTCUSDc` | 14 | 0 | 0 | 0 | 0 | **14** |
| `B6` | `BTCUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |
| `B7` | `BTCUSDc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `E1` | `EURUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `E2` | `EURUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `E3` | `EURUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `G1` | `GBPUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `G2` | `GBPUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `J1` | `USDJPYc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `O1` | `USOILc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `O2` | `USOILc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `T1` | `USTECc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `X1` | `XAUUSDc` | 11 | 0 | 0 | 0 | 0 | **11** |
| `X2` | `XAUUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `X3` | `XAUUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `X4` | `XAUUSDc` | 2 | 0 | 0 | 0 | 0 | **2** |
| `X5` | `XAUUSDc` | 4 | 0 | 0 | 0 | 0 | **4** |
| `X6` | `XAUUSDc` | 5 | 0 | 0 | 0 | 0 | **5** |
| `X7` | `XAUUSDc` | 28 | 2 | 0 | 3 | 12 | **11** |
| `X8` | `XAUUSDc` | 3 | 0 | 0 | 0 | 0 | **3** |
| `X9` | `XAUUSDc` | 1 | 0 | 0 | 0 | 0 | **1** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `X7` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-24T12:15:00+00:00` | `3622.29` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-24T13:45:00+00:00` | `3616.26` | `TRAIL` | `+1.38R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-25T09:30:00+00:00` | `3524.29` | `TP` | `+1.40R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-11-25T13:15:00+00:00` | `3511.51` | `TRAIL` | `+0.91R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T05:30:01.138000+00:00` | `60414.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=86986523) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T09:00:01.137000+00:00` | `3648.17` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=87810749) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T10:15:01.938000+00:00` | `1.30845` | `TRAIL` | `+0.76R` | Trade present in data/paper_trading.sqlite3 (position_id=88051597) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-01T14:33:00.976000+00:00` | `3630.22` | `MANUAL` | `+0.00R` | Trade present in data/paper_trading.sqlite3 (position_id=89028705) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-02T16:59:39.809000+00:00` | `1.30037` | `TRAIL` | `+0.69R` | Trade present in data/paper_trading.sqlite3 (position_id=94419377) but missing in backtest manifest. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-02T19:15:01.396000+00:00` | `59642.6` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=94687798) but missing in backtest manifest. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-03T06:30:00+00:00` | `3664.19` | `TRAIL` | `+0.92R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `BUY` | `2026-12-03T09:30:00+00:00` | `3665.45` | `TP` | `+2.65R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `X8` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-03T12:35:37.608000+00:00` | `3748.24` | `BE` | `+0.01R` | Trade present in data/paper_trading.sqlite3 (position_id=98709403) but missing in backtest manifest. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-04T07:30:02.615000+00:00` | `3641.07` | `MANUAL` | `+0.73R` | Trade present in data/paper_trading.sqlite3 (position_id=102599329) but missing in backtest manifest. |
| `X7` | `BT_ONLY_UNEXPLAINED` | `SELL` | `2026-12-04T13:15:00+00:00` | `3632.76` | `SL` | `-1.00R` | Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T09:30:00.887000+00:00` | `44518.9` | `TP` | `+1.31R` | Trade present in data/paper_trading.sqlite3 (position_id=106503130) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T16:00:10.793000+00:00` | `42189.6` | `SL` | `-1.00R` | Trade present in data/btc_b2_paper_trading.sqlite3 (position_id=ccfe17ed-4632-4165-b834-873d486ff1b9) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-05T18:45:02.701000+00:00` | `43388.8` | `SL` | `-1.00R` | Trade present in data/btc_b2_paper_trading.sqlite3 (position_id=7694abd3-f99a-401e-924d-bcc27d221fe0) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-06T01:00:01.379000+00:00` | `43081.6` | `SL` | `-1.03R` | Trade present in data/paper_trading.sqlite3 (position_id=108207656) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T03:15:02.443000+00:00` | `46969.1` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=111294240) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T05:48:00.613000+00:00` | `3758.12` | `TRAIL` | `+2.11R` | Trade present in data/paper_trading.sqlite3 (position_id=111833302) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T06:15:01.897000+00:00` | `48135.7` | `SL` | `-1.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=9f09ca23-b5c2-42f7-b24f-2b5ecb9ffd75) but missing in backtest manifest. |
| `B3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T12:09:01.567000+00:00` | `47323.1` | `TRAIL` | `+1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=113328060) but missing in backtest manifest. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T13:45:01.342000+00:00` | `3761.91` | `TP` | `+1.40R` | Trade present in data/paper_trading.sqlite3 (position_id=113754260) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-07T13:48:02.192000+00:00` | `3766.22` | `TRAIL` | `+0.79R` | Trade present in data/paper_trading.sqlite3 (position_id=113768445) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-07T16:00:02.873000+00:00` | `160.345` | `MANUAL` | `+1.08R` | Trade present in data/paper_trading.sqlite3 (position_id=114548729) but missing in backtest manifest. |
| `B3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T13:12:01.764000+00:00` | `47480.4` | `TRAIL` | `+0.93R` | Trade present in data/paper_trading.sqlite3 (position_id=118207149) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T13:30:01.312000+00:00` | `3759.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=118291547) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T14:10:02.339000+00:00` | `160.683` | `MANUAL` | `+0.39R` | Trade present in data/paper_trading.sqlite3 (position_id=118510290) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T14:20:01.206000+00:00` | `81.02` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=118553035) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T15:06:19.320000+00:00` | `3786.89` | `TRAIL` | `+2.19R` | Trade present in data/paper_trading.sqlite3 (position_id=118922214) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T16:00:11.871000+00:00` | `1.30114` | `TP` | `+1.20R` | Trade present in data/gbp_g1_paper_trading.sqlite3 (position_id=b2f13db5-9f20-4daa-8150-4a466bba9fc8) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-08T16:48:06.149000+00:00` | `3768.5` | `MANUAL` | `-0.04R` | Trade present in data/paper_trading.sqlite3 (position_id=119337515) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-08T19:30:01.540000+00:00` | `81.727` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=119662491) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T02:15:03.870000+00:00` | `160.982` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=120527714) but missing in backtest manifest. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T02:30:02.076000+00:00` | `47236.9` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=120581471) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T04:18:01.443000+00:00` | `3782.07` | `TRAIL` | `+1.34R` | Trade present in data/paper_trading.sqlite3 (position_id=121027571) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T09:30:04.354000+00:00` | `48288.1` | `SL` | `-1.05R` | Trade present in data/paper_trading.sqlite3 (position_id=122089559) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T12:00:00.133000+00:00` | `1.30354` | `TRAIL` | `+0.53R` | Trade present in data/gbp_g2_paper_trading.sqlite3 (position_id=4d902622-a16f-4a64-9574-cb7df1e85e59) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-09T12:09:01.541000+00:00` | `3773.39` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=122533511) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T14:53:41.533000+00:00` | `3794.61` | `TRAIL` | `+0.59R` | Trade present in data/xau_x2_paper_trading.sqlite3 (position_id=1390b39d-c4f6-4306-872a-edde15dfa7b4) but missing in backtest manifest. |
| `B6` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-09T17:15:02.564000+00:00` | `50913.4` | `SL` | `-1.34R` | Trade present in data/btc_b6_paper_trading.sqlite3 (position_id=b3fd1a4e-0968-442c-bc73-13f5ecd034c1) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T02:40:16.894000+00:00` | `49015.9` | `TRAIL` | `+2.60R` | Trade present in data/btc_b7_paper_trading.sqlite3 (position_id=82ba5887-29e0-423b-8997-f19c5eab4dee) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T04:15:02.047000+00:00` | `48903.1` | `SL` | `-1.00R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=97c9ef0e-60d7-45bf-bb67-374992407b80) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T05:30:04.854000+00:00` | `48580.4` | `TRAIL` | `+0.64R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=07a84610-5ec6-4e16-ae63-6d04981789da) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T08:00:02.627000+00:00` | `1.30248` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=127240976) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T15:19:02.701000+00:00` | `47745.6` | `SL` | `-1.02R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=d2fd734d-fef4-4690-b0b7-90d6b5d19682) but missing in backtest manifest. |
| `E1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-10T15:34:05.517000+00:00` | `1.07948` | `SL` | `-1.01R` | Trade present in data/eur_e1_paper_trading.sqlite3 (position_id=9e8c04b3-3324-4d68-bb7f-55c57929e07d) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T16:03:34.612000+00:00` | `47229.8` | `SL` | `-0.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=281e078f-6cfe-4815-b1ee-900128971f6f) but missing in backtest manifest. |
| `E2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T16:03:37.552000+00:00` | `1.07914` | `BE` | `+0.00R` | Trade present in data/eur_e2_paper_trading.sqlite3 (position_id=0f4a2ea3-2378-4c65-b3a0-086b69360c1a) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T17:32:08.397000+00:00` | `3719.3` | `TRAIL` | `+1.57R` | Trade present in data/paper_trading.sqlite3 (position_id=130520845) but missing in backtest manifest. |
| `G2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-10T19:46:03.291000+00:00` | `1.29102` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=130899976) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T06:15:02.306000+00:00` | `3650.46` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=132666441) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T08:20:11.059000+00:00` | `46284.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=133286644) but missing in backtest manifest. |
| `O1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-11T13:05:01.289000+00:00` | `77.604` | `SL` | `-1.01R` | Trade present in data/usoil_o1_paper_trading.sqlite3 (position_id=c088a050-729b-47d0-b5af-a6ce1b2f6610) but missing in backtest manifest. |
| `E3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-11T18:00:03.083000+00:00` | `1.07734` | `TRAIL` | `+0.91R` | Trade present in data/eur_e3_paper_trading.sqlite3 (position_id=59cd0073-63ef-455a-b0fb-58fe60576120) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-12T07:30:00.784000+00:00` | `47602.3` | `SL` | `-1.00R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=cef856d2-6a66-478c-9d81-4d4f09c140fd) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-12T13:30:00.997000+00:00` | `47866.4` | `SL` | `-1.00R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=84ea5dbe-2238-4457-9cc1-8d3bf0c34c02) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-12T15:30:03.130000+00:00` | `48189.6` | `TRAIL` | `+0.75R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=cca4e3c0-3bec-41f8-a25e-6f1fb59b6043) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-13T07:48:01.514000+00:00` | `48605.7` | `TRAIL` | `+1.86R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=47917bff-3008-49d1-8408-8d589a36ade0) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-13T16:45:01.321000+00:00` | `47577.2` | `SL` | `-0.00R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=59a9af03-dc80-450c-85c9-044d38c45be2) but missing in backtest manifest. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-13T18:25:00.915000+00:00` | `48052.6` | `SL` | `-1.01R` | Trade present in data/btc_b1_paper_trading.sqlite3 (position_id=12ef19e4-6c0f-43df-9f00-bdee189b9b7f) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-14T06:00:00.849000+00:00` | `161.58` | `MANUAL` | `+1.13R` | Trade present in data/paper_trading.sqlite3 (position_id=140019058) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-14T07:30:01.901000+00:00` | `3706.21` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=140333655) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-14T08:30:04.067000+00:00` | `47060.9` | `TRAIL` | `+2.57R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=8aa1c12d-8bb2-4123-9c96-dd1ef8195a82) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-14T09:25:01.741000+00:00` | `46920.8` | `MANUAL` | `+0.08R` | Trade present in data/paper_trading.sqlite3 (position_id=140773924) but missing in backtest manifest. |
| `E2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-14T10:15:01.073000+00:00` | `1.07586` | `TRAIL` | `+0.84R` | Trade present in data/paper_trading.sqlite3 (position_id=140907081) but missing in backtest manifest. |
| `O2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-14T10:20:01.968000+00:00` | `77.768` | `SL` | `-1.00R` | Trade present in data/usoil_o2_paper_trading.sqlite3 (position_id=e89a2b56-228e-4482-8b94-dd5d01c1267e) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-14T11:45:04.839000+00:00` | `46809.2` | `SL` | `-1.01R` | Trade present in data/btc_b5_paper_trading.sqlite3 (position_id=1d0cfa3e-0af9-40b8-bce1-fae4894dcd21) but missing in backtest manifest. |
| `T1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T06:20:01.033000+00:00` | `26193` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=144696209) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T08:20:00.671000+00:00` | `3701.04` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=145140661) but missing in backtest manifest. |
| `E1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T11:00:03.513000+00:00` | `1.07402` | `BE` | `+0.18R` | Trade present in data/eur_e1_paper_trading.sqlite3 (position_id=563fdce2-0216-4dbb-8277-930b325c0167) but missing in backtest manifest. |
| `X6` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-15T17:21:01.830000+00:00` | `3704.3` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=147914088) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T00:40:02.312000+00:00` | `44516.4` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=148668315) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T06:00:04.083000+00:00` | `44709.5` | `TRAIL` | `+1.62R` | Trade present in data/paper_trading.sqlite3 (position_id=149876829) but missing in backtest manifest. |
| `B1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T06:20:02.781000+00:00` | `44565.1` | `TRAIL` | `+0.83R` | Trade present in data/paper_trading.sqlite3 (position_id=149942347) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T09:05:01.428000+00:00` | `3662.57` | `TP` | `+1.44R` | Trade present in data/paper_trading.sqlite3 (position_id=150609023) but missing in backtest manifest. |
| `E3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T10:30:02.167000+00:00` | `1.07157` | `TP` | `+1.39R` | Trade present in data/eur_e3_paper_trading.sqlite3 (position_id=0de560da-3aa0-4a4d-96de-b506b0e95426) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T12:00:30.053000+00:00` | `3659.74` | `TP` | `+2.16R` | Trade present in data/paper_trading.sqlite3 (position_id=151246448) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T14:45:01.668000+00:00` | `3643.1` | `TRAIL` | `+1.49R` | Trade present in data/paper_trading.sqlite3 (position_id=152143985) but missing in backtest manifest. |
| `J1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T15:00:06.872000+00:00` | `161.863` | `SL` | `-1.00R` | Trade present in data/jpy_j1_paper_trading.sqlite3 (position_id=3d1f5a0c-d1c0-4cd5-b71d-c591ed733e51) but missing in backtest manifest. |
| `B7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T15:05:02.370000+00:00` | `43197.2` | `TRAIL` | `+0.88R` | Trade present in data/paper_trading.sqlite3 (position_id=152309631) but missing in backtest manifest. |
| `X8` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-16T16:00:03.499000+00:00` | `3619.27` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=152657779) but missing in backtest manifest. |
| `O2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-16T17:35:01.731000+00:00` | `77.822` | `TRAIL` | `+0.61R` | Trade present in data/usoil_o2_paper_trading.sqlite3 (position_id=b841aec2-e9f5-4631-93bc-134eec5a6277) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-16T18:30:03.754000+00:00` | `42639.2` | `TP` | `+1.68R` | Trade present in data/paper_trading.sqlite3 (position_id=153186094) but missing in backtest manifest. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:30:01.818000+00:00` | `3684.35` | `TP` | `+1.93R` | Trade present in data/paper_trading.sqlite3 (position_id=155278681) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T07:50:01.379000+00:00` | `3682.46` | `BE` | `+0.06R` | Trade present in data/paper_trading.sqlite3 (position_id=155333681) but missing in backtest manifest. |
| `B4` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-17T10:45:03.227000+00:00` | `45424.9` | `BE` | `+0.03R` | Trade present in data/btc_b4_paper_trading.sqlite3 (position_id=41f5b11a-b0c4-499a-bb0b-a51bc1a24800) but missing in backtest manifest. |
| `X5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T12:30:01.575000+00:00` | `3684.59` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=156298534) but missing in backtest manifest. |
| `O2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-17T13:00:01.777000+00:00` | `80.139` | `TRAIL` | `+1.62R` | Trade present in data/usoil_o2_paper_trading.sqlite3 (position_id=6b8c757b-1b9e-40d8-817f-88e1058675d3) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-17T14:05:01.198000+00:00` | `3668.89` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=156799806) but missing in backtest manifest. |
| `B3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T02:06:02.994000+00:00` | `44974.3` | `TRAIL` | `+0.96R` | Trade present in data/paper_trading.sqlite3 (position_id=158971124) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-18T02:30:01.443000+00:00` | `44619.9` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=159066136) but missing in backtest manifest. |
| `X8` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T07:45:03.366000+00:00` | `3668.2` | `TRAIL` | `+1.36R` | Trade present in data/paper_trading.sqlite3 (position_id=159985655) but missing in backtest manifest. |
| `E3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T09:00:03.689000+00:00` | `1.07171` | `TRAIL` | `+1.57R` | Trade present in data/eur_e3_paper_trading.sqlite3 (position_id=20af1b4d-1274-4d2f-a33e-66d0975768bd) but missing in backtest manifest. |
| `T1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T09:20:08.379000+00:00` | `27261.2` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=160381768) but missing in backtest manifest. |
| `E2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T12:30:34.961000+00:00` | `1.07069` | `TRAIL` | `+1.74R` | Trade present in data/eur_e2_paper_trading.sqlite3 (position_id=fa25f10d-9ced-4072-af51-c3938b45b276) but missing in backtest manifest. |
| `X3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T13:00:01.798000+00:00` | `3656.44` | `TP` | `+1.48R` | Trade present in data/paper_trading.sqlite3 (position_id=161058617) but missing in backtest manifest. |
| `G1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:15:03.738000+00:00` | `1.27862` | `TRAIL` | `+0.84R` | Trade present in data/gbp_g1_paper_trading.sqlite3 (position_id=b6c800c3-f5b7-4ad5-b4cb-e3d2c88843f0) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T14:43:03.499000+00:00` | `3633.35` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=161608268) but missing in backtest manifest. |
| `X3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T15:45:03.509000+00:00` | `3632.47` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=161927872) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:30:01.652000+00:00` | `45840.1` | `SL` | `-1.04R` | Trade present in data/paper_trading.sqlite3 (position_id=162387663) but missing in backtest manifest. |
| `X4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T18:35:02.863000+00:00` | `3656.26` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=162398604) but missing in backtest manifest. |
| `X1` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-18T19:20:01.512000+00:00` | `3652.09` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=162452157) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-19T07:45:02.070000+00:00` | `47058` | `BE` | `+0.06R` | Trade present in data/paper_trading.sqlite3 (position_id=163257349) but missing in backtest manifest. |
| `B2` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-19T10:00:02.152000+00:00` | `47038.7` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=163443085) but missing in backtest manifest. |
| `B5` | `DB_ONLY_UNEXPLAINED` | `BUY` | `2026-12-21T02:45:01.809000+00:00` | `45825.3` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=166778344) but missing in backtest manifest. |
| `E2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T08:00:03.473000+00:00` | `1.0674` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=167893433) but missing in backtest manifest. |
| `X3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T10:45:01.635000+00:00` | `3644.61` | `TP` | `+1.58R` | Trade present in data/paper_trading.sqlite3 (position_id=168482979) but missing in backtest manifest. |
| `X4` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T11:45:01.190000+00:00` | `3641.71` | `TP` | `+1.60R` | Trade present in data/paper_trading.sqlite3 (position_id=168670378) but missing in backtest manifest. |
| `X9` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T11:45:01.190000+00:00` | `3641.71` | `TRAIL` | `+1.66R` | Trade present in data/xau_x9_paper_trading.sqlite3 (position_id=ca17ab57-6f58-4511-a812-6905426241f0) but missing in backtest manifest. |
| `X2` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T12:05:02.304000+00:00` | `3639.72` | `TP` | `+1.35R` | Trade present in data/paper_trading.sqlite3 (position_id=168736745) but missing in backtest manifest. |
| `X3` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T16:30:02.732000+00:00` | `3627.7` | `TRAIL` | `+0.89R` | Trade present in data/paper_trading.sqlite3 (position_id=170043185) but missing in backtest manifest. |
| `X7` | `DB_ONLY_UNEXPLAINED` | `SELL` | `2026-12-21T19:00:04.190000+00:00` | `3617.92` | `SL` | `-1.00R` | Trade present in data/paper_trading.sqlite3 (position_id=170345669) but missing in backtest manifest. |

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-11-09T11:30:00+00:00` | `- vs TRAIL` | `- vs +0.91R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-12T06:45:00+00:00` | `- vs TRAIL` | `- vs +1.90R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-12T13:15:00+00:00` | `- vs TRAIL` | `- vs +1.43R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-13T14:00:00+00:00` | `- vs SL` | `- vs -1.00R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-13T15:30:00+00:00` | `- vs SL` | `- vs -1.00R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-16T14:00:00+00:00` | `- vs SL` | `- vs -1.00R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-18T10:15:00+00:00` | `- vs TRAIL` | `- vs +0.98R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-18T14:45:00+00:00` | `- vs TP` | `- vs +1.12R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-19T09:30:00+00:00` | `- vs TRAIL` | `- vs +0.95R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-20T12:00:00+00:00` | `- vs TRAIL` | `- vs +0.53R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `SELL` | `2026-11-20T14:30:00+00:00` | `- vs TRAIL` | `- vs +1.18R` | DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap |
| `X7` | `BT_ONLY_DATA_OR_GATE` | `BUY` | `2026-11-27T19:45:00+00:00` | `- vs TP` | `- vs +1.77R` | tick_gap_gt_120s (184591.0s) |
| `X7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-04T12:15:01.662000+00:00` | `MANUAL vs TP` | `+0.89R vs +1.40R` | exit_outcome_mismatch: db=MANUAL (+0.89R) vs bt=TP (+1.40R) |
| `X7` | `LIFECYCLE_DRIFT` | `BUY` | `2026-12-07T06:15:01.054000+00:00` | `MANUAL vs TRAIL` | `+1.07R vs +0.91R` | exit_outcome_mismatch: db=MANUAL (+1.07R) vs bt=TRAIL (+0.91R) |
| `X7` | `LIFECYCLE_DRIFT` | `SELL` | `2026-12-21T10:15:03.675000+00:00` | `TP vs TRAIL` | `+1.91R vs +1.47R` | exit_outcome_mismatch: db=TP (+1.91R) vs bt=TRAIL (+1.47R) |

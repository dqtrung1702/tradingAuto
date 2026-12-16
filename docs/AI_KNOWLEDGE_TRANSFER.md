# AI KNOWLEDGE TRANSFER PLAYBOOK — CẨM NANG BÀN GIAO TOÀN DIỆN KIẾN TRÚC, TƯ DUY & LOGIC HỆ THỐNG RADARTRADING

> **Mục đích tối thượng của tài liệu này:** Truyền đạt **100% mô hình tư duy (mental model), kiến trúc thực thi, công thức toán học vi cấu trúc, hợp đồng kiểm thử (unit-test contracts), quy trình đồng bộ khép kín và toàn bộ các "bẫy kỹ thuật" (landmines)** của dự án **RadarTrading** để **bất kỳ mô hình AI nào** (Claude, GPT, Gemini, Antigravity, Cursor, Copilot...) khi tiếp nhận dự án đều có thể phát triển, sửa lỗi và tối ưu hóa tiếp **chính xác tuyệt đối ngay từ lần đầu — không đoán mò, không lệch chuẩn, không lặp lại lỗi cũ**.

---

## 1. TƯ DUY CỐT LÕI & BẤT BIẾN KIẾN TRÚC (CORE MENTAL MODEL & INVARIANTS)

Trước khi đọc hay sửa bất kỳ dòng code nào, trợ lý AI bắt buộc phải nắm vững **6 bất biến kiến trúc** sau:

1. **Kiến trúc Thuần WebApp + CLI Định lượng (`100% Pure FastAPI + Python Scripts`):**
   - Toàn bộ runtime chạy trong tiến trình FastAPI (`app/main.py`, mặc định `http://127.0.0.1:8000`), kết nối trực tiếp với **MetaTrader 5 Terminal** trên Windows (tài khoản **Exness Cent `USC`** hoặc **Standard `USD`**).
   - Các tác vụ định lượng định kỳ chạy qua bộ CLI trong `scripts/` và 3 prompt tự động hóa trong `prompts/`.
   - **TUYỆT ĐỐI CẤM** tạo thư mục đóng gói desktop hay biên dịch `.exe` (`PyInstaller`, `Nuitka`).

2. **Kiến trúc "Cá Thể Luồng Độc Lập Ngang Hàng" (`24 Peer-Entity Flows` trên `7 Symbols`):**
   - Toàn hệ thống hiện vận hành **`7` mã chính thức (`LIVE_SYMBOLS`)** với **`24` luồng giao dịch hoàn toàn độc lập ngang hàng** (mỗi luồng chỉ thuộc về 1 mã duy nhất).
   - Về mặt tổ chức code, `24` luồng được điều phối bởi 2 bộ quản lý song song trong `app/main.py`:
     - **`SMCAutoManager` (`app/smc_auto.py` — `6` luồng lõi đang bật):** Quản lý 7 worker `SMCAutoEngine` (mỗi mã 1 engine). Mỗi engine có tối đa 2 khe luồng lõi: **Slot 1 (`X1 / B1 / G1 / J1` — Institutional POI Retest; riêng `XAU X1`, `GBP G1`, `JPY J1` bật `l1_ob_only=True`)** và **Slot 2 (`X5 / E1` — Behavioral Key Liquidity SFP trên `XAU X5`, `EUR E1`)**. Mã nào tắt khe nào trong `SymbolStrategyProfile` (`enable_luong_1=False` hoặc `enable_luong_2=False`) thì khe đó ở trạng thái `OFF` cứng.
     - **`ExperimentalFlowManager` (`app/experimental_flows.py` — `18` luồng chuyên biệt):** Quản lý 18 worker `ExperimentalFlowRunner` độc lập (`XAU X2, X3, X4, X6, X7, X8`, `BTC B2, B3, B4, B5, B6, B7`, `GBP G2`, `EUR E2, E3`, `USTEC T1`, `USOIL O1, O2`). *(Lưu ý lịch sử: tên file là `experimental_flows.py` để giữ tương thích API/DB, nhưng trong thực tế đây là **18 luồng chiến lược chuyên hóa chính thức**!)*.
   - **Quy tắc độc lập tuyệt đối giữa 24 luồng:**
     - Mỗi luồng chỉ được giữ tối đa **`1` vị thế đang mở (`MAX_OPEN_PER_FLOW = 1`)**.
     - **KHÔNG có trần tổng số lệnh mở toàn danh mục**, toàn bộ 24 luồng **không khóa lẫn nhau** (đã tắt khóa chéo `BTC_SAME_SIDE_SL_COOLDOWN_HOURS = 0.0`, tách riêng 2 khe khớp Live cho `Slot 1` & `Slot 2` trong `SMCAutoEngine`) và **hoàn toàn độc lập với lệnh mở tay (`origin="manual"`, `magic=0`)** — lệnh `manual` không bao giờ chặn luồng Auto và mặc định `protect_manual_positions=False` để luồng nào chỉ tự quản lý lệnh của luồng đó.
     - Mỗi luồng tự quyết định chế độ **`LIVE MT5`** hoặc **`PAPER Cô Lập`** riêng của mình. Khi chạy `PAPER`, mỗi luồng ghi vào một file SQLite riêng biệt chuẩn hóa theo `data/<prefix>_<flow_id>_paper_trading.sqlite3` (`data/xau_x1..x8_*`, `data/btc_b1..b7_*`, `data/jpy_j1_*`, `data/gbp_g1..g2_*`, `data/eur_e1..e3_*`, `data/ustec_t1_*`, `data/usoil_o1..o2_*`), **không bao giờ trộn chung** với DB đối soát vị thế thật `data/paper_trading.sqlite3` của `LiveMT5TradingService`.

3. **Fail-Closed An Toàn Tiền Thật (`app/execution_mode.py`):**
   - Không còn biến `TRADING_MODE` toàn cục quyết định thay cho luồng. Trạng thái hiệu lực (`effective_mode`) của từng luồng chỉ nhận 1 trong 4 giá trị: `OFF`, `PAPER`, `LIVE`, `BLOCKED`.
   - Nếu một luồng được cấu hình `live_mode=True` nhưng MT5 mất kết nối IPC hoặc không đọc được tài khoản ➔ luồng chuyển sang **`BLOCKED` (Fail-Closed: đứng im báo lỗi, TUYỆT ĐỐI KHÔNG âm thầm rơi xuống chạy Paper)**.
   - Nghiêm cấm đổi `Paper ⇄ Live` hoặc đổi khung thời gian (`trigger_tf/setup_tf/macro_tf`) của một luồng khi chính luồng đó đang có vị thế mở (`HTTP 409` / `ValueError`).

4. **Không Nhìn Trước Tương Lai (`100% Causal / Closed-Bar Only`):**
   - Mọi phép tính cấu trúc (`confirmed_swings`, `determine_structure_bias`), vùng POI, râu quét SFP, Wilder RSI và EMA đều chỉ chạy trên **cây nến đã đóng hoàn tất** (`bar_open + timeframe_delta <= quote_time`).
   - Nến MT5 là giá **Bid**: lệnh `BUY` khớp ở `Ask` (thoát ở `Bid`), lệnh `SELL` khớp ở `Bid` (thoát ở `Ask`).

5. **Quy Luật Vi Cấu Trúc Khung Nhỏ (Bất Biến Sống Còn của chiến lược):**
   - Khi hạ khung Trigger xuống `1min / 3min / 5min / 9min`, `ATR_trigger` co nhỏ theo $\sqrt{\Delta t}$, nhưng **độ dài râu quét thanh khoản phụ (secondary stop-hunt wick) và độ giãn spread tại cản HTF là hằng số vật lý của tài sản** (không hề co nhỏ theo khung nến!).
   - **TUYỆT ĐỐI CẤM** áp trần ATR hẹp của khung `15m` (`1.8× / 2.2× ATR_trig`) hay co tuyến tính $\sqrt{\text{tf}/15}$ cho các luồng khung nhỏ (`XAU L8 3m`, `BTC B1/B2 5m`, `JPY J1 5m`, `USTEC T1 5m`, `USOIL U1 5m`, `XAU L1/L4/L5/L7 9m`, `BTC B4 9m`). Mọi luồng khung nhỏ bắt buộc phải có bộ override `sl_min_dist, sl_max_dist, tp_floor, tp_ceiling, max_sl_atr (3.4–4.5×), max_sl_chase_atr (4.8–5.5×)` tương xứng với biên độ mỏ Setup/Macro.

6. **Đồng Bộ 1:1 Giữa Runtime — Backtest Live-Parity — 3 Scheduled Automations (`AGENTS.md` Mục 3):**
   - Bất kỳ thay đổi nào trong `app/` **bắt buộc phải phản chiếu 1:1** sang `scripts/backtest_live_parity.py`, `scripts/portfolio_replay.py` và rà soát đồng bộ cả 3 pipeline tự động hóa (`tuning_*`, `build_daily_liquidity_map.py`, `monthly_strategy_audit.py`) cùng Web UI và `docs/`.

7. **Backtest-First, Trung Thực & Không Viết Comment (`AGENTS.md` Mục 1, 2):**
   - Sửa logic chiến lược/rủi ro phải có backtest True Live-Parity trong `scratch/` (`Net R`, `PF`, `Win%`, `MaxDD`, `Saved SL` vs `Clipped Win`), qua Walk-Forward `Half-1/Half-2`, vùng `Plateau`, `Rejected Expectancy < 0` và `Marginal Value` dương từng bộ lọc trước khi áp dụng vào `app/` / SQLite. Số liệu âm hoặc đánh đổi bất lợi: báo cáo để người dùng quyết định, giữ nguyên code.
   - Mọi sai lệch Backtest ↔ Live phải tìm nguyên nhân gốc và báo cáo; cấm look-ahead, cấm loại lệnh thua/chọn giai đoạn đẹp, cấm giấu lỗi. Không viết comment/giải thích trong code.

---

## 2. BẢNG TỔNG HỢP ĐỘI HÌNH 24 LUỒNG TRÊN 7 MÃ (MASTER FLOW MATRIX)

> *Lưu ý:* Cột **Mode Seed** là cấu hình gốc trong `SymbolStrategyProfile` / seed `experimental_flow_configs`; runtime luôn ưu tiên trạng thái thực tế đang lưu trong `data/paper_trading.sqlite3`. Chủ tài khoản có thể bật/tắt hoặc chuyển `Paper ⇄ Live` bất kỳ luồng nào trên Web UI mà không cần sửa code. Mọi biên SL/TP dưới đây tự động co giãn theo **`Rolling Median ATR_15m` 25 ngày** (`resolve_dynamic_sl_tp_bounds`, deadband `±10%` + sàn `% giá`).

| # | Mã (`Symbol`) | Mã Luồng | Engine Quản Lý | Mode Seed | Bộ Khung (`Trig / Setup / Macro`) | Mô Hình Chiến Lược (`poi_kind`) | Cửa Sổ Phiên (`UTC`) | Đồng Thuận & Bộ Lọc Đặc Thù | Dải SL / TP Tuyệt Đối & Trần ATR | Nhãn `origin` Live SQLite | File SQLite Khi Chạy Paper Cô Lập |
| :-: | :--- | :---: | :--- | :---: | :---: | :--- | :---: | :--- | :--- | :---: | :--- |
| 1 | `BTCUSDc` | **`B1`** | `SMCAutoEngine` (Slot 1) | `LIVE` | `5m / 1h / 4h` | `3-Zone POI Stack` (`OB + FVG`) | `24/7` *(trừ Rollover)* | `sw=3`, `disp=0.80`, `1h == 4h`, khiên `EMA21_4H 0.25x`, Wall Gate | `SL [420..1000]`, `TP [672..1750]`, `RR=1.6`, `max_sl=4.2x` | `auto_b1` *(tương thích `auto_smc`)* | `data/btc_b1_paper_trading.sqlite3` |
| 2 | `BTCUSDc` | **`B2`** | `ExperimentalFlow` | `LIVE` | `15m / 1h / 4h` | `ema_pullback` | `24/7` *(trừ Rollover)* | `sw=3`, `disp=0.50`, `max_body=1.60`, `1h == 4h`, khiên `EMA21_4H 0.25x` | `SL [420..1150]`, `TP [700..1900]`, `RR=1.6`, `max_sl=2.8x` | `auto_b2` | `data/btc_b2_paper_trading.sqlite3` |
| 3 | `BTCUSDc` | **`B3`** | `ExperimentalFlow` | `LIVE` | `9m / 20m / 4h` | `breaker_ob` | `24/7` *(trừ Rollover)* | `sw=3`, `disp=0.60`, khiên `EMA21_4H 0.25x` | `SL [420..1050]`, `TP [700..1800]`, `RR=1.6`, `max_sl=3.4x` | `auto_b3` | `data/btc_b3_paper_trading.sqlite3` |
| 4 | `BTCUSDc` | **`B4`** | `ExperimentalFlow` | `PAPER` | `15m / 1h / 4h` | `v_reversal_breakout` | `24/7` *(trừ Rollover)* | `1h (sw=2)` **ngược** `4h (sw=3)`, `stretch >= 1.0 ATR_4h`, Box `18`, `max_ov_e21=0.55` | `SL [420..1150]`, `TP [700..1900]`, `RR=1.6`, `max_sl=2.8x` | `auto_b4` | `data/btc_b4_paper_trading.sqlite3` |
| 5 | `BTCUSDc` | **`B5`** | `ExperimentalFlow` | `LIVE` | `15m / 1h / 4h` | `swing_sweep_div` | `24/7` *(trừ Rollover)* | Intact Swing 60 nến `15m`, Wilder `RSI <=38 / >=62`, `mid_cool >= 6.0` | `SL [420..1150]`, `TP [700..1900]`, `RR=1.6`, `max_sl=2.8x` | `auto_b5` | `data/btc_b5_paper_trading.sqlite3` |
| 6 | `BTCUSDc` | **`B6`** | `ExperimentalFlow` | `PAPER` | `15m / 1h / 4h` | `liq_breakout` | `24/7` *(trừ Rollover)* | `sw=3`, `score >= 2.75`, `exclude_htf_swing=True`, `EMA21_1H <= 2.0x`, Wall Gate | `SL [420..1150]`, `TP [620..1850]`, `RR=1.60`, `max_sl=2.8x` | `auto_b6` | `data/btc_b6_paper_trading.sqlite3` |
| 7 | `BTCUSDc` | **`B7`** | `ExperimentalFlow` | `LIVE` | `5m / 15m / 1h` | `liq_flip_retest` | `24/7` *(trừ Rollover)* | `sw=3`, `15m == 1h`, `score >= 2.90`, cản `OB 1H/4H >= 0.90R`, Wall Gate | `SL [380..950]`, `TP [520..1550]`, `RR=1.45`, `max_sl=3.6x` | `auto_b7` | `data/btc_b7_paper_trading.sqlite3` |
| 8 | `XAUUSDc` | **`X1`** | `SMCAutoEngine` (Slot 1) | `LIVE` | `5m / 1h / 4h` | `3-Zone POI Stack` (`Strong OB` only) | Âu–Mỹ `06–20 UTC` | `l1_ob_only=True`, `sw=2`, `disp=0.55`, `buf=0.70`, `max_chase=2.5`, Wall Gate | `SL [10..22]`, `TP [15..34]`, `RR=1.6` | `auto_x1` *(tương thích `auto_l1`/`auto_smc`)* | `data/xau_x1_paper_trading.sqlite3` |
| 9 | `XAUUSDc` | **`X2`** | `ExperimentalFlow` | `LIVE` | `5m / 15m / 1h` | `liq_breakout` | Âu–Mỹ `06–20 UTC` | `15m == 1h`, **`HTF 2h == 1h` (`htf_bias_tf="2h"`)**, `score >= 2.50`, `exclude_htf_swing=True`, `disp=0.60`, Wall Gate | `SL [10.5..24]`, `TP [13.5..35]`, `RR=1.35`, `max_sl=4.0x` | `auto_x2` | `data/xau_x2_paper_trading.sqlite3` |
| 10 | `XAUUSDc` | **`X3`** | `ExperimentalFlow` | `LIVE` | `15m / 1h / 4h` | `liq_flip_retest` | Âu–Mỹ `06–20 UTC` | `score >= 3.00`, `exclude_htf_swing=True`, `disp=0.50`, `retest_win=16`, Wall Gate | `SL [10..26]`, `TP [14..38]`, `RR=1.40`, `max_sl=2.6x` | `auto_x3` | `data/xau_x3_paper_trading.sqlite3` |
| 11 | `XAUUSDc` | **`X4`** | `ExperimentalFlow` | `LIVE` | `5m / 1h / 4h` | `breaker_ob` | Âu–Mỹ `06–20 UTC` | Tách Breaker OB từ `X1`, `disp=0.55`, `sw=2`, `max_chase=2.5` | `SL [10..22]`, `TP [15..34]`, `RR=1.6` | `auto_x4` | `data/xau_x4_paper_trading.sqlite3` |
| 12 | `XAUUSDc` | **`X5`** | `SMCAutoEngine` (Slot 2) | `LIVE` | `15m / 1h / 4h` | `Key Liquidity SFP` | Xuyên 3 phiên | `sw=3`, `score >= 3.00`, **`exclude_htf_swing=True`** | Theo `RiskProfile` XAU (`1.8x ATR`), `RR=1.6` (Opposing `[1.3..2.0R]`) | `auto_x5` *(tương thích `auto_l2`)* | `data/xau_x5_paper_trading.sqlite3` |
| 13 | `XAUUSDc` | **`X6`** | `ExperimentalFlow` | `LIVE` | `3m / 9m / 45m` | `sfp_sweep` | Xuyên 3 phiên | `sw=3`, `score >= 3.00`, **`exclude_htf_swing=True`** | `SL [12..25]`, `TP [15..32.5]`, `RR=1.3`, `max_sl=4.5x` | `auto_x6` | `data/xau_x6_paper_trading.sqlite3` |
| 14 | `XAUUSDc` | **`X7`** | `ExperimentalFlow` | `LIVE` | `15m / 1h / 4h` | `ema_pullback` | Âu–Mỹ `06–20 UTC` | `sw=2`, `disp=0.40`, bắt buộc `1h == 4h` | `TP [10.5..28]`, `RR=1.4` (`2.2x ATR`) | `auto_x7` | `data/xau_x7_paper_trading.sqlite3` |
| 15 | `XAUUSDc` | **`X8`** | `ExperimentalFlow` | `LIVE` | `15m / 1h / 4h` | `range_breakout` | Âu–Mỹ `06–20 UTC` | `sw=3`, `disp=0.50`, Box `20` nến, bắt buộc `1h == 4h` | Theo `RiskProfile` XAU (`2.2x ATR`), `RR=1.5` | `auto_x8` | `data/xau_x8_paper_trading.sqlite3` |
| 16 | `GBPUSDc` | **`G1`** | `SMCAutoEngine` (Slot 1) | `PAPER` | `15m / 1h / 4h` | `3-Zone POI Stack` (`Strong OB` only) | Xuyên 3 phiên | `l1_ob_only=True`, `sw=2`, `disp=0.50`, `buf=0.80`, **`max_chase=1.75`**, FVG Inducement Shield | `SL [9.0..18.5p]`, `TP [12.5..30p]`, `RR=1.6` | `auto_g1` *(tương thích `auto_smc`)* | `data/gbp_g1_paper_trading.sqlite3` |
| 17 | `GBPUSDc` | **`G2`** | `ExperimentalFlow` | `PAPER` | `15m / 1h / 4h` | `liq_breakout` | Âu–Mỹ `06–20 UTC` | `1h == 4h`, **`HTF 4h` (`htf_bias_tf="4h"`)**, `exclude_htf_swing=True`, Wall Gate | `SL [15..36p]`, `TP [20..68p]`, `RR=1.4`, `max_sl=3.2x` | `auto_g2` | `data/gbp_g2_paper_trading.sqlite3` |
| 18 | `EURUSDc` | **`E1`** | `SMCAutoEngine` (Slot 2) | `LIVE` | `30m / 1h / 4h` | `Key Liquidity SFP` *(Tắt Slot 1)* | Âu–Mỹ `06–20 UTC` | `enable_luong_1=False`, `buf=0.80`, `max_pen=1.00`, `wick=1.20`, `score >= 2.50` | `SL [7.5..15.0p]`, `TP [10.9..26p]`, `RR=1.6` | `auto_e1` *(tương thích `auto_l2`)* | `data/eur_e1_paper_trading.sqlite3` |
| 19 | `EURUSDc` | **`E2`** | `ExperimentalFlow` | `PAPER` | `15m / 1h / 4h` | `liq_breakout` | Âu–Mỹ `06–20 UTC` | `1h == 4h`, `exclude_htf_swing=True`, Wall Gate | `SL [12..30p]`, `TP [16..56p]`, `RR=1.4`, `max_sl=3.2x` | `auto_e2` | `data/eur_e2_paper_trading.sqlite3` |
| 20 | `EURUSDc` | **`E3`** | `ExperimentalFlow` | `PAPER` | `15m / 1h / 4h` | `liq_flip_retest` | Âu–Mỹ `06–20 UTC` | `exclude_htf_swing=True`, `retest_win=16`, Wall Gate | `SL [12..30p]`, `TP [16..56p]`, `RR=1.4`, `max_sl=3.2x` | `auto_e3` | `data/eur_e3_paper_trading.sqlite3` |
| 21 | `USDJPYc` | **`J1`** | `SMCAutoEngine` (Slot 1) | `PAPER` | `30m / 1h / 4h` | `3-Zone POI Stack` (`Strong OB` only, *Tắt Slot 2*) | Âu–Mỹ `06–20 UTC` | `enable_luong_2=False`, `l1_ob_only=True`, `1h == 4h`, `sw=2`, **`max_chase=1.75`** | `SL [0.14..0.28]`, `TP [0.20..0.45]`, `RR=1.5`, `max_sl=3.8x` | `auto_j1` *(tương thích `auto_smc`)* | `data/jpy_j1_paper_trading.sqlite3` |
| 22 | `USTECc` | **`T1`** | `ExperimentalFlow` *(Tắt Slot 1 & 2)* | `LIVE` | `5m / 15m / 1h` | `swing_sweep_div` | **`06:00–13:00 UTC`** (`13h–20h VN`) | Intact Swing 60 nến `5m`, Wilder `RSI <=38 / >=62`, `mid_cool >= 6.0` | `SL [38..130]`, `TP [50..220]`, `RR=1.35`, `max_sl=3.6x` | `auto_t1` | `data/ustec_t1_paper_trading.sqlite3` |
| 23 | `USOILc` | **`O1`** | `ExperimentalFlow` *(Tắt Slot 1 & 2)* | `PAPER` | `5m / 15m / 1h` | `v_reversal_breakout` | **`13:00–20:00 UTC`** (`20h–03h VN`) | `15m (sw=2)` **ngược** `1h (sw=3)`, `stretch >= 1.0 ATR_1h`, Box `18`, `max_ov_e21=0.45` | `SL [0.26..0.85]`, `TP [0.33..1.38]`, `RR=1.3`, `max_sl=3.6x` | `auto_o1` | `data/usoil_o1_paper_trading.sqlite3` |
| 24 | `USOILc` | **`O2`** | `ExperimentalFlow` *(Tắt Slot 1 & 2)* | `PAPER` | `5m / 15m / 1h` | `liq_breakout` | Âu–Mỹ `06–20 UTC` | `15m == 1h`, **`HTF 4h == 1h` (`htf_bias_tf="4h"`)**, `exclude_htf_swing=True`, Wall Gate | `SL [0.26..0.85]`, `TP [0.38..1.65]`, `RR=1.4`, `max_sl=4.0x` | `auto_o2` | `data/usoil_o2_paper_trading.sqlite3` |

> *(Lưu ý lịch sử: `XAU L3/L6`, `BTC B2/B5` và `GBP L2` đã bị loại bỏ sau kiểm định thực nghiệm; `XAU L4, L5, L7` từng gộp vào `X1` rồi tách đôi thành **`X1` Strong OB + `X4` Breaker OB** trên `5m/1h/4h` — không bao giờ tạo lại `L3..L7 / B2 / B5 / GBP L2`)*.

---

## 3. BẢN ĐỒ MÃ NGUỒN & THỨ TỰ ƯU TIÊN CẤU HÌNH (CODE TOPOLOGY & SSOT PRECEDENCE)

### 3.1 Phân cấp Nguồn Sự Thật Duy Nhất (2-Layer Configuration Precedence)
1. **Tầng Mặc định Bất biến trong Code (`app/configs/`):**
   - `symbol_profiles.py`: `LIVE_SYMBOLS` (7 mã), `SymbolStrategyProfile` (bộ TF, bật/tắt L1/L2, override SL/TP khung nhỏ cho L1/L2, cờ `is_24_7`, `l1_ob_only`, `l1_align_setup`, `l1_london_ny_only`, `l2_exclude_htf_swing`).
   - `risk_profiles.py`: `SymbolRiskProfile` (chuẩn cơ sở 15m + `ref_price`, `ref_atr_15m`, `min_sl_pct_floor`), `compute_regime_scale_factor()` & `resolve_dynamic_sl_tp_bounds()` (co giãn động theo `Rolling Median ATR_15m` 25 ngày = `2,400` nến `15m`, deadband `±10%` + sàn `% giá`), `TRADE_RISK_FRACTION = 0.02`, `FLOW_DAILY_STOP_R = -3.0`, `BE_TRIGGER_RR = 1.2`.
   - `plan_profiles.py`: `SymbolPlanProfile` (khung tính Swings & Dealing Range, luôn kéo đủ `2,450` nến `15min`, bật/tắt `enable_daily_anchor`, trọng số phiên Á/Âu/Mỹ, `base_min_pool_score`, `weekend_min_pool_score`), có hỗ trợ ghi đè nóng `0ms` qua `configs/symbol_plan_overrides.json`.
   - `macro_calendar_config.py`: `WATCHED_CURRENCIES`, `TIER1_KEYWORDS` (`Fed, BoE, ECB, BoJ, EIA Crude Oil`), đệm trước tin `20 phút` / sau tin `25–45 phút`, `PRE_NEWS_SHIELD_MIN_PROFIT_R = 0.35`.
   - `strategy_constants.py`: `BUILDER_VERSION = 28`, hằng số `Luồng 1 V2`, `Luồng 2 V3`, `BTC_SAME_SIDE_SL_COOLDOWN_HOURS = 0.0` (tắt khóa chéo giữa các luồng BTC), `DEAD_ROLLOVER` (`21:00–00:29 UTC`), `TIMEFRAME_PRESETS` và `TUNING_RULES` (7 cổng cứng).
2. **Tầng Cấu hình Động Runtime trên Đĩa (`data/paper_trading.sqlite3` — Hot-Reload `5s`):**
   - Bảng **`paper_symbol_auto_state` (khóa chính `symbol`)**: Lưu trạng thái động và mọi override của 6 luồng lõi (`SMCAutoEngine`). Khi một trường override trong DB là `NULL` (`None`), Engine tự động fallback về giá trị trong `SymbolStrategyProfile` / `SymbolRiskProfile`.
   - Bảng **`experimental_flow_configs` (khóa chính `flow_id`)**: Lưu JSON cấu hình của cả 18 luồng chuyên biệt kèm `updated_at_msc` tăng đơn điệu. Lần đầu tiên khởi tạo nếu bảng rỗng, hệ thống tự seed từ `DEFAULT_EXPERIMENTAL_FLOWS` + `configs/experimental_flows_config.json` + `configs/btc_flows_config.json`; từ đó về sau **SQLite là SSOT duy nhất** cho cả Web UI lẫn `scripts/update_smc_params.py`.
3. **Bản đồ Thanh khoản & Lịch Tin Đỏ Động (`data/daily_liquidity_map.json` — In-Process 1H Auto-Rebuild `< 5s` + Hot-Reload `0ms`):**
   - Được `app/liquidity_context.py` cache trong RAM theo `os.path.getmtime()` (0ms I/O khi file không đổi). FastAPI Runtime (`app/main.py` → `rebuild_all_symbols_plan_sync` trong `app/plan_api.py`) tự động đồng bộ nến đa khung theo ranh giới `15min + 5s` và tự động tính lại Map Plan 7 mã tại mỗi mốc **đóng nến `1h + 5s` (`XX:00:05 UTC`)** với `as_of_utc` nhân quả (`PDH/PDL` & `Daily/Weekly Anchor` lúc `00:00:05 UTC`, `Asian H-L` lúc `07:00:05 UTC`, `London H-L` lúc `12:00:05 UTC`, `NY/COMEX/ETF H-L` lúc `21:00:05 UTC`), đồng thời ghi nối vào kho Point-In-Time `data/map_plan_history/*.parquet` để `liq_flip_retest` Live, Backtest và Tuning khớp `1:1`. Khi `scripts/build_daily_liquidity_map.py`, Runtime 1H hoặc Web UI `/api/plan/*` ghi nguyên tử (`.tmp -> replace`), mọi luồng nhận ngay ở tick kế tiếp.

### 3.2 Bản đồ Trách nhiệm Từng Module Runtime (`app/`)
- `app/main.py`: Lifespan khởi tạo `MT5MarketDataService`, `LiveMT5TradingService`, `SMCAutoManager`, `ExperimentalFlowManager`, các `PaperTradingService` cô lập cho từng slot L1/L2, định tuyến REST API & render 2 giao diện (`/` = `xau_dashboard.html` + `xau_app.js`; `/support` = `index.html` + `plan_panel.html` + `analysis_panel.html` + `app.js`).
- `app/market_data.py`, `app/parquet_store.py` & `app/ohlcv_store.py`: Poll batch tick MT5 (`poll_interval=1.0s`, seed `latest_tick` tươi `<=15s` ngay vòng đầu, idle backoff tối đa `2.0s` chống hụt tick FX), downsample ghi `data/parquet_ticks/`, resample 23 khung thời gian lưu `data/ohlcv/` và tự động vá lỗ hổng 3 pha (`Smart Delta OHLCV Catch-up` tính động số nến thiếu lên tới `10,000` nến + `Background Chunked 2h Tick Backfill` tối đa `7 ngày` có lọc giờ nghỉ cuối tuần FX/Gold + tự động kích hoạt lại khi MT5 mất kết nối `> 60s` rồi có lại, chỉ `warm_up(allow_open=False)` không bắn lệnh trễ).
- `app/smc_strategy.py` & `app/indicators.py` & `app/smc_data_quality.py`: Hàm toán học thuần (pure functions) — Wilder ATR(14), Wilder RSI(14), `confirmed_swings`, `determine_structure_bias` (4 trạng thái), `find_institutional_pois`, `find_standalone_sfp_sweep`, `has_mss_displacement`, `check_smart_antitrap_shield`, lọc nến rỗng/dị biệt.
- `app/smc_auto.py`: `SMCAutoEngine` & `SMCAutoManager` (6 luồng lõi đang bật).
- `app/experimental_flows.py`: `ExperimentalFlowRunner` & `ExperimentalFlowManager` (18 luồng chuyên biệt).
- `app/live_trading.py` & `app/smc_risk.py`: Khớp lệnh thật MT5 (`order_send`), định cỡ volume `2%` equity, đối soát `sync_positions_with_mt5()` fail-closed, thực thi vòng đời 4 nấc riêng từng ticket Auto theo `origin` của chính luồng mở lệnh (`Pre-News BE`, `Auto BE 1.2R`, `Partial 50% + Momentum Extension 3 nấc / Defensive Lock 38%`; mặc định `protect_manual_positions=False` không đụng vào lệnh `Manual`) và ngắt mạch ngày `-3.0R/luồng`.
- `app/paper_trading.py` & `app/paper_store.py`: Động cơ khớp lệnh giả lập trên tick thật + lớp lưu trữ SQLite giao dịch nguyên tử (`BEGIN IMMEDIATE`).
- `app/liquidity_context.py`, `app/plan_api.py`, `app/econ_calendar.py`: Quản lý Map Plan V3, `check_news_blackout`, `check_pre_news_shield`, `adjust_tp_for_htf_barriers`, `check_htf_wall_room_gate`.
- `app/tuning_journal.py` & `app/routine_state.py`: Ghi nhật ký sự kiện `signal / blocked / filled` vào `data/tuning/live_journal.jsonl` và tổng hợp bộ nhớ xuyên phiên `data/routine_context_state.json` (100% Read-Only `?mode=ro` trên SQLite).
- `app/notifier.py` & `app/symbol_specs.py` & `app/bridge_api.py`: Định tuyến Telegram đa kênh theo mã (vòng đời vị thế, Circuit Breaker và tự động gửi nội dung Map Plan mới mỗi khi `daily_liquidity_map.json` cập nhật; đã bỏ cảnh báo kế hoạch giá `L3 -> L4`), quy ước hợp đồng Exness Cent/USD và REST Bridge API.

---

## 4. ĐẶC TẢ LOGIC CHIẾN LƯỢC, SL/TP & VÒNG ĐỜI LỆNH (EXACT QUANTITATIVE LOGIC)

### 4.1 Động cơ Xu hướng Cấu trúc 4 Trạng thái (`determine_structure_bias`)
Xét 2 đỉnh xoay đã xác nhận gần nhất ($H_1, H_2$) và 2 đáy xoay đã xác nhận gần nhất ($L_1, L_2$) với cửa sổ đối xứng `left = right = swing_left` (tuyệt đối không nhìn nến tương lai chưa đóng):
1. **Uptrend ($H_2 > H_1 \land L_2 > L_1$):** Trả về `"buy"`, **trừ khi** giá đóng nến cuối cùng đã sập xuyên dưới $L_2$ ($C_{\text{last}} < L_2$) ➔ lật tức thì sang `"sell"` (`Bearish ChoCH`).
2. **Downtrend ($H_2 < H_1 \land L_2 < L_1$):** Trả về `"sell"`, **trừ khi** $C_{\text{last}} > H_2$ ➔ lật tức thì sang `"buy"` (`Bullish ChoCH`).
3. **Tam giác Nén (`Compression`: $H_2 < H_1 \land L_2 > L_1$):** Trả về **`None` (Khóa mở lệnh chống whipsaw)** cho tới khi $C_{\text{last}} > H_2$ (`"buy"`) hoặc $C_{\text{last}} < L_2$ (`"sell"`).
4. **Loa kèn Mở rộng (`Broadening`: $H_2 > H_1 \land L_2 < L_1$):** Nếu $C_{\text{last}}$ phá biên thì theo chiều phá; nếu nằm trong biên thì theo cực trị hình thành gần thời điểm hiện tại hơn.

### 4.2 Công thức Chấm điểm Hợp lưu Luồng 2 V3 (`find_standalone_sfp_sweep`)
Mỗi mỏ thanh khoản cấp `major` chưa bị nến đóng xuyên thủng (`Live Invalidation` cho mọi mỏ `persistent_sr=False`; riêng `weekly_sr_anchor` có `persistent_sr=True` được phép đổi vai Hỗ trợ ↔ Kháng cự suốt tuần) được tính điểm hiệu dụng:
$$S_{\text{eff}} = S_{\text{base}} + 0.5\,\mathbb{I}_{\text{cluster}} + \begin{cases}+1.0 & \text{Setup đồng pha Macro} \\ -1.0 & \text{Setup ngược pha Macro} \\ 0 & \text{Setup = None}\end{cases} + 0.5\,\mathbb{I}_{\text{thân thuận chiều}} + 0.3\,\mathbb{I}_{\text{Discount/Premium}}$$
- *(Chốt chặn chống lách luật)*: Khi Setup ngược pha Macro (`-1.0đ`) và mã cho phép `allow_counter_setup=True`, điểm gốc mỏ ngoại lai bị kẹp trần `MAX_COUNTER_EXT_POOL_SCORE = 3.15` trước khi trừ `1.0đ` để không đè chết bộ lọc ngược xu hướng.
- Tín hiệu SFP đạt chuẩn khi: $S_{\text{eff}} \ge S_{\min}$, độ xuyên râu $\text{min\_pen} \times \text{ATR} \le \text{Penetration} \le \text{max\_pen} \times \text{ATR}$, và tỷ lệ râu từ chối $\text{Wick}/\text{Body} \ge \text{min\_wick}$ **hoặc** $\text{Wick}/\text{Range} \ge 0.35$.

### 4.3 Đặc tả 2 Mô hình Đảo chiều Chuyên biệt Mới (`v_reversal_breakout` & `swing_sweep_div`)
1. **`v_reversal_breakout` (`BTC B6`, `USOIL U1`):**
   - Đón nhịp đảo chiều chữ V sớm khi khung `Setup` đã bẻ gãy cấu trúc sang chiều mới (`side = setup_bias(left=swing_left) != None`), nhưng khung `Macro` (`left = macro_swing_left or swing_left`) vẫn chưa lật sang `side` (`macro_bias != side`).
   - Bắt buộc giá đóng cửa khung Setup vượt qua `EMA21_setup` theo chiều `side` (`s_close > s_ema21` cho `buy`, `<` cho `sell`).
   - Bắt buộc độ căng quá đà trước đó trên khung Macro đạt `stretch >= min_stretch_atr` (`1.0× ATR_macro`), đo từ `EMA21_macro` tới đáy/đỉnh 24 nến Setup gần nhất.
   - Kích hoạt khi nến `Trigger` có thân `>= displacement_mult * ATR_trig` đóng phá hộp `breakout_lookback` (`18` nến Trigger trước đó) với khoảng bứt phá `<= max_chase_atr * ATR_trig`.
2. **`swing_sweep_div` (`BTC B7`, `USTEC T1`):**
   - Quét tối đa 3 đỉnh/đáy xoay trong `div_lookback_bars` (`60` nến Trigger gần nhất, cách nến hiện tại tối thiểu `swing_left + 1` nến): mặc định `allow_double_sweep=False` yêu cầu chưa có râu nào chọc qua `p1` (`BTC B7`); khi bật `allow_double_sweep=True` (`USTEC T1`, bắt nhịp Stop-Hunt 2 lần trên `5m`) cho phép quét nhịp 2 miễn chưa có nến trung gian nào đóng cửa phá `p1` (`close >= pl` / `<= ph`) và râu mới quét sâu hơn mọi râu trước đó tối thiểu `min_pen * ATR_trig` trong khi tổng độ lệch khỏi `p1` vẫn `<= max_pen * ATR_trig`.
   - Tại đỉnh/đáy gốc `p1`: Wilder `RSI(14)` phải đạt cực trị thật sự (`RSI[p1] <= 38.0` cho `buy`, `RSI[p1] >= 62.0` cho `sell`).
   - Giữa `p1 + 1` và `i - 1`: RSI phải có nhịp hạ nhiệt thực chất **`mid_cool >= 6.0` điểm RSI** (`max(RSI[p1+1:i]) - RSI[p1] >= 6.0` cho `buy`, `RSI[p1] - min(RSI[p1+1:i]) >= 6.0` cho `sell`) — chống bắt phân kỳ giả trên 2 nến sát nhau đang rơi tự do.
   - Tại nến kích hoạt `i`: Râu nến quét qua giá `p1` trong dải `[min_pen, max_pen] * ATR_trig`, đóng rút ngược vào trong (`wick/body >= min_wick` hoặc `wick/range >= 0.35`) kèm phân kỳ Wilder RSI `>= 2.0` điểm (`RSI[i] >= RSI[p1] + 2.0` cho `buy`, `RSI[i] <= RSI[p1] - 2.0` cho `sell`).

### 4.4 Chuỗi Tính Toán SL / TP Chuẩn 1:1 Giữa Live & Backtest
1. **Điểm neo vùng cản & `50% CE`:** Nếu vùng POI (không phải SFP) có độ dày `zone_upper - zone_lower > 1.5 * ATR_trig` (`THICK_ZONE_CE_THRESHOLD_ATR`), điểm bảo vệ neo vào trung điểm **`50% Consequent Encroachment`** thay vì biên xa để không phình SL vô lý.
2. **Đệm ATR & Chốt chặn `max_sl_chase_atr`:** `local_buffer = min(ATR_trig * buffer_atr_mult, ATR_trig * eff_buf_cap)`. Nếu khoảng cách SL thô `raw_sl_dist > max_sl_chase_atr * ATR_trig` ➔ **hủy bỏ tín hiệu ngay lập tức** (`sl_chase_filter`, không bóp méo kẹp ép một kèo đã trôi quá xa).
3. **Kẹp dải `[min_dist, max_dist]`:**
   - Nếu luồng có override `sl_min_dist` / `sl_max_dist` ➔ ưu tiên dùng override; ngược lại dùng `SymbolRiskProfile` co giãn theo `max_tf_scale = clamp(sqrt(tf_min / 15), 0.75, 1.15)`.
   - Trong giờ Phiên Mỹ (`14:00 <= hour_utc <= 21:00`), `max_dist *= 1.25`, sau đó kẹp trần bởi `atr_sl_cap = ATR_trig * eff_max_sl_atr` (luôn bảo đảm `max_dist >= min_dist`).
4. **Tính TP & Co TP Trước Cản Cứng HTF (`adjust_tp_for_htf_barriers`):**
   - Khoảng TP ban đầu lấy từ mỏ đối ứng (`[1.3R, 2.0R]` trên L2) hoặc `risk * primary_rr`, kẹp trong `[tp_floor, tp_ceiling]`.
   - Sau đó **cả 20 luồng** đều gọi `liquidity_context.adjust_tp_for_htf_barriers(...)` kéo TP đặt trước các bức tường cản cứng đối diện (`PMH/PML, PWH/PWL, PDH/PDL, D1 High/Low`) một khoảng đệm `0.15 * ATR_trig` (nếu phần thưởng còn lại vẫn đạt tối thiểu `>= 1.2R`).

### 4.5 Vòng Đời Bảo Vệ Vị Thế Live 4 Nấc (`app/live_trading.py` & `app/smc_risk.py`)
1. **Nấc 1 — `Pre-News Shield`:** Trong vòng `20 phút` trước tin đỏ Tier-1 của đồng tiền liên quan, mọi vị thế Auto Live đang lãi nổi `>= +0.35R` được dời SL về `Entry ± be_offset`.
2. **Nấc 2 — `Auto Break-Even`:** Khi lãi nổi đạt `>= +1.2R` (`BE_TRIGGER_RR`), dời SL về `Entry ± be_offset`.
3. **Nấc 3 — `Partial Close 50%` tại `85% TP`:** Khi giá đi được `>= 85%` quãng đường từ Entry tới TP gốc, đóng một phần `50%` khối lượng (nếu `volume >= 2 * volume_min`) để bỏ túi lợi nhuận thực.
4. **Nấc 4 — Phân nhánh Xung lực theo khung `trigger_tf` của luồng (fallback `15min` nếu `< 14` nến):**
   - Khớp 1:1 giữa `live_trading.py::_get_cached_15m_frame`, `paper_api.py::_get_paper_momentum_frame` và `scripts/backtest_live_parity.py::_prep_f15_momentum`: đọc khung `trigger_tf` thực tế của luồng Auto (lệnh `manual` hoặc khi thiếu nến mới fallback `15min`).
   - Nếu cây nến gần nhất có xung lực mạnh thuận chiều và không đâm vào tường vĩ mô (`MACRO_WALL_KINDS`) ➔ **`Momentum TP Extension`** (nới TP thêm tối đa `3` nấc, đồng thời cuốn chiếu SL khóa lãi cao dần).
   - Nếu xung lực suy yếu / rút râu ➔ **`Defensive Profit Lock`** (khóa cứng SL của phần volume còn lại tại mức `38%` quãng TP `~ +0.68R`).

### 4.6 Trạng Thái Thực Tế Các Chốt Chặn Cấp Danh Mục (Cực Kỳ Quan Trọng!)
- **ĐANG BẬT (ACTIVE):**
  1. Trần `1` vị thế mở / luồng (`MAX_OPEN_PER_FLOW = 1`).
  2. Khiên giao phiên giãn spread `Dead Rollover` (`21:00 – 00:29 UTC` / `04:00 – 07:30 GMT+7`) trên toàn bộ 20 luồng.
  3. Khiên Tin Đỏ `check_news_blackout` trên **toàn bộ 16 luồng LIVE** (cả lõi lẫn chuyên biệt) và `L1 Paper`. *(Riêng `L2 Paper` và luồng chuyên biệt `Paper` chủ đích không khóa tin đỏ để thu thập mẫu đối chứng)*.
  4. Ngắt mạch lỗ ngày **`-3.0R` UTC riêng từng luồng (`FLOW_DAILY_STOP_R`)** áp dụng cho **4 trụ cột phi-FX biến động cao: `XAUUSDc`, `BTCUSDc`, `USTECc`, `USOILc`**. *(Nhóm Forex `EURUSDc, GBPUSDc, USDJPYc` được miễn trừ chủ đích — có unit test `test_daily_stop_not_applied_to_forex` kiểm tra cứng hợp đồng này!)*.
- **ĐANG TẠM BYPASS CHỦ ĐÍCH (INTENTIONALLY BYPASSED — KHÔNG TỰ Ý BẬT LẠI):**
  - `Circuit Breaker` (2 lệnh SL liên tiếp nghỉ 120 phút cấp mã) và `Session Loss Limit` (`8%` vốn đầu phiên) hiện đang tạm bypass theo quyết định kiến trúc độc lập từng luồng (trạng thái khai báo tường minh trong `smc_risk.py::get_risk_controls_manifest()`). AI không được coi đây là "bug quên bật" trừ khi người dùng yêu cầu bật lại.

---

## 5. TÁM "BẪY CHẾT NGƯỜI" ĐÃ TỪNG XẢY RA — TUYỆT ĐỐI CẤM LẶP LẠI (HISTORICAL LANDMINES)

| # | Tên Bẫy Kỹ Thuật | Nguyên Nhân Gốc & Hậu Quả Thực Tế | Quy Tắc Bắt Buộc Phải Tuân Thủ |
| :-: | :--- | :--- | :--- |
| **1** | **Bẫy kiểm tra chuỗi `"USD" in symbol`** | `"USTECc"` (`U-S-T-E-C`) và `"USOILc"` (`U-S-O-I-L`) **KHÔNG chứa chuỗi con `"USD"`**! Các biểu thức `any(c in sym for c in ("BTC", "XAU", "JPY", "EUR", "GBP", "USD"))` từng bỏ lọt cả 2 mã này, làm chúng rơi xuống nhánh fallback SL `0.2%`, TP `0.8%`! | Luôn tra cứu qua `get_symbol_profile(sym)` / `get_risk_profile(sym)`, hoặc nếu kiểm tra chuỗi phải có mặt đầy đủ `("USTEC", "NAS100", "USOIL", "WTI")`. |
| **2** | **Bẫy làm tròn số chữ số thập phân (`digits`)** | Mặc định `else 5` (chuẩn FX `1.08634`) làm tròn sai cho Chỉ số Mỹ và Dầu thô trên Map Plan, API và biểu đồ JS. | Quy ước chuẩn toàn hệ thống: **`2` số lẻ** cho `BTC, XAU, GOLD, USTEC, NAS100`; **`3` số lẻ** cho `JPY, USOIL, WTI`; **`5` số lẻ** cho các cặp FX còn lại (`GBPUSD, EURUSD...`). |
| **3** | **Bẫy thiếu tiền tố `origin` trong `paper_store.py`** | `LiveMT5TradingService` gửi lệnh thật `mt5.order_send()` **trước**, rồi mới gọi `store.upsert_live_position(pos, origin=...)`. Khi thêm `T1/U1` mà quên thêm `"auto_t"`, `"auto_u"` vào `_is_supported_position_origin()`, lệnh tiền thật khớp xong thì SQLite ném lỗi crash đối soát! | Khi thêm bất kỳ họ luồng mới nào (ví dụ `C1 -> auto_c1`), nơi ĐẦU TIÊN phải cập nhật và viết unit test là `app/paper_store.py::_is_supported_position_origin()`. |
| **4** | **Bẫy ô nhiễm chéo qua bảng đơn `paper_auto_state (id=1)`** | Trước đây `save_auto_state(..., symbol=sym)` ghi đè luôn dòng đơn `paper_auto_state WHERE id=1`, khiến mã mới chưa có dòng riêng trong `paper_symbol_auto_state` đọc nhầm dòng `id=1` và kế thừa nhầm `l1_live_mode=True` của mã khác. | Khi có `symbol`, chỉ đọc/ghi `paper_symbol_auto_state`. Dùng `store.has_symbol_auto_state(sym)` để biết mã đã được seed vào DB hay chưa (nếu chưa thì lấy mặc định từ `SymbolStrategyProfile`, không lấy `3min/9min/1h` rỗng). |
| **5** | **Bẫy mã `specialized_only` (`enable_luong_1=False` & `enable_luong_2=False`)** | Hàm `is_forex_l2_only_symbol(sym)` chỉ kiểm tra `not prof.enable_luong_1`. Với `USTECc` & `USOILc` (tắt cả L1 lẫn L2), nếu chỉ hỏi `is_forex_l2_only_symbol` thì hệ thống tưởng nhầm chúng là mã chạy L2! | Luôn kiểm tra tường minh cả `_is_l1_profile_enabled()` (`prof.enable_luong_1`) **và** `_is_l2_profile_enabled()` (`prof.enable_luong_2`) trong `smc_auto.py`, `execution_mode.py`, `routine_state.py`, `main.py` và bộ `scripts/tuning_*.py`. |
| **6** | **Bẫy câu lệnh DDL `CREATE TABLE` trong Transaction** | Đặt `CREATE TABLE IF NOT EXISTS` bên trong `close_position()` / `open_position()` khiến driver `sqlite3` của Python tự phát lệnh **implicit commit**, phá vỡ tính nguyên tử (`atomicity`) của giao dịch đóng/mở lệnh. | Mọi lệnh DDL `CREATE TABLE` / `ALTER TABLE` chỉ được phép nằm duy nhất trong `PaperStore.initialize()`. |
| **7** | **Bẫy lệch khung Momentum `Near-TP`, `be_offset` Paper & hàm tải Map** | 1) `live_trading.py::_get_cached_15m_frame` đọc `trigger_tf` của từng luồng Auto (fallback `15min`), nên nếu `paper_api.py` hoặc `backtest_live_parity.py` ép cứng `15min` (hoặc Paper dùng `spec.tick_size` thay vì `risk_profile.be_offset`) sẽ làm lệch điểm chốt `BE / Momentum Extension / DefLock 38%`.<br>2) Gọi tên hàm cũ không tồn tại trong `try...except` làm tắt ngầm `Pre-News Shield`, hoặc đọc khóa `"currency"` thay vì mảng `"currencies"`. | Cả `live_trading.py`, `paper_api.py` và `scripts/backtest_live_parity.py` (`_prep_f15_momentum`) đều ưu tiên `trigger_tf` của luồng (`>= 14` nến, fallback `15min`) và dùng chung `get_risk_profile(sym).be_offset`; dùng `liquidity_context.load_liquidity_map()` và đọc tập hợp `win.get("currencies")`. |
| **8** | **Bẫy tách file JSON trong `ExperimentalFlowManager`** | Unit test `test_experimental_flows_5_isolated_paper_runners` kiểm tra chế độ truyền file JSON tùy chỉnh: file `xau_flows.json` chỉ được chứa đúng `{"L8","L9","L10"}` và `btc_flows.json` chỉ chứa `{"B3","B4","B6","B7"}`. | Ở chế độ JSON (`_use_db_config=False`), luồng ngoài XAU & BTC (`T1, U1,...`) phải lưu sang `self.extra_config_path` (`extra_flows_config.json`), không nhét vào `xau_flows.json`. |

---

## 6. CÔNG THỨC CHUẨN KHI MỞ RỘNG HOẶC CẬP NHẬT HỆ THỐNG (STEP-BY-STEP RECIPES)

### 6.1 Công thức Thêm Một Mã Mới hoặc Luồng Chuyên Biệt Mới (End-to-End 10 Điểm Chạm)
Giả sử cần triển khai thêm luồng mới `X1` cho mã `XYZUSDc`:
1. **Hợp đồng sàn & Cấu hình SSOT (`app/symbol_specs.py` & `app/configs/`):**
   - Khai báo contract size / tick size / digits trong `app/symbol_specs.py` (nếu là mã mới).
   - Thêm mã vào `LIVE_SYMBOLS` và `SYMBOL_STRATEGY_PROFILES` (`symbol_profiles.py`), `SYMBOL_RISK_PROFILES` (`risk_profiles.py`), `SYMBOL_PLAN_PROFILES` (`plan_profiles.py`), và tiền tệ liên quan vào `liquidity_context.py::resolve_symbol_currencies` + `macro_calendar_config.py`.
2. **Lưu trữ & Định danh Origin (`app/paper_store.py`):**
   - Đăng ký tiền tố `"auto_x"` vào `_is_supported_position_origin()`.
3. **Động cơ Thực thi (`app/experimental_flows.py` hoặc `app/smc_auto.py`) & `app/live_trading.py`:**
   - Khai báo `ExperimentalFlowConfig` (chú ý đặt `db_path="data/<sym>_x1_paper_trading.sqlite3"` riêng biệt và tuân thủ **Quy luật SL/TP khung nhỏ Mục 1.5**).
   - Cập nhật nhận diện symbol trong `live_trading.py::_compute_auto_swing_sl_tp` và `_enforce_live_portfolio_guard` (nếu thuộc nhóm biến động cao cần ngắt mạch `-3.0R` thì cập nhật đồng bộ cả `smc_risk.py` và `scripts/portfolio_replay.py`).
4. **Thông báo & Plan API (`app/notifier.py`, `app/config.py`, `app/plan_api.py`):**
   - Thêm nhãn hiển thị trong `notifier.py::_format_origin_label`, buffer cảnh báo trong `_default_plan_buffer_for_symbol`, chat ID tùy chọn trong `config.py` + `.env template`, và số lẻ làm tròn trong `plan_api.py::_round_for_symbol`.
5. **Backtest True Live-Parity (`scripts/backtest_live_parity.py` & `scripts/portfolio_replay.py`):**
   - Thêm mã luồng vào `--flows` mặc định, ánh xạ `db_path` Paper trong `_load_actual_db_trades()`, và đảm bảo nhánh `poi_kind` truyền đủ 100% tham số (`session_start_utc`, `session_end_utc`, `sl_tp_overrides`, `live_cent_mode`).
6. **Automation 1 — Tin Đỏ `today_events`, Kiểm toán Parity 24h & Tinh chỉnh Tham số `04:00` (`tools/parity_drift_audit.py`, `scripts/build_daily_liquidity_map.py`, `scripts/tuning_*.py` & `prompts/smc_param_tuning_prompt.md`):**
   - Kiểm tra `FLOW_TUNABLE_PARAMS_BY_POI` trong `tuning_common.py`, nhánh `specialized_only` trong `tuning_build_dataset.py` & `tuning_report.py`, và cập nhật tổng số luồng trong tiêu đề báo cáo + prompt.
7. **Bản đồ Thanh khoản In-Process `1H` (`app/main.py`, `app/plan_api.py`, `app/econ_calendar.py` & `scripts/build_daily_liquidity_map.py`):**
   - Cập nhật `_round_price()` và chạy thử để xác nhận mã mới sinh đủ `key_levels > 0`.
8. **Automation 2 — Kiểm toán Tháng `09:00 ngày 01` (`scripts/monthly_strategy_audit.py`, `app/routine_state.py`, `prompts/monthly_strategy_audit_prompt.md`):**
   - Ánh xạ `auto_x* -> X*`, thêm vào `flow_catalog` và `_role_label()`.
9. **Giao diện Web UI (`app/templates/` & `app/static/js/`):**
   - Thêm tab luồng vào `xau_dashboard.html` + định dạng `pxDec` trong `xau_app.js`.
   - Thêm nút chọn mã vào `index.html` + `SUPPORTED_SYMBOLS`, `symbolDigits`, `symbolEmoji` trong `app.js` + `plan_panel.html`.
10. **Tài liệu & Kiểm thử Toàn Diện Chống Lọt Lỗi:**
    - Cập nhật `README.md`, `configs/README.md`, `docs/*.md`, viết unit test phủ kín mọi ngóc ngách / edge cases của logic mới, chạy đầy đủ các file unit test liên quan (và quét full test suite `unittest discover` khi chạm cấu hình/logic dùng chung) + `node --check`, và khởi động lại Uvicorn server.

### 6.2 Công thức Khi Sửa Logic Tín Hiệu hoặc Tối Ưu Tham Số SL/TP Hiện Hữu
- **Tra cứu bắt buộc trước khi optimize:** Đọc đầy đủ **Mục 3 — Sổ tay Thủ thuật Chẩn đoán & Tối ưu Tham số Thực chiến** trong [`docs/OPTIMIZATION.md`](OPTIMIZATION.md) (bao gồm quy tắc phối hợp 4 tham số độ rộng TP `primary_rr + tp_floor + tp_ceiling + l2_max_opposing_rr`, phân biệt 2 nhóm luồng `TR` hụt đích vs `TR` gồng sóng, kỹ thuật `Fast Lifecycle Replay`, chống chia vụn cỡ mẫu và bẫy di chứng SQLite Tầng 2).
- Nếu thay đổi logic sinh ứng viên hoặc công thức tính SL/TP trong `smc_strategy.py` / `smc_auto.py` / `experimental_flows.py`:
  1. Cập nhật tương ứng 1:1 trong `scripts/backtest_live_parity.py` và ghi đè đồng bộ dòng cấu hình đang lưu trong `data/paper_trading.sqlite3` (`paper_symbol_auto_state` / `experimental_flow_configs`).
  2. Cập nhật tương ứng 1:1 trong `scripts/tuning_build_dataset.py` & `scripts/tuning_common.py`, đồng thời **tăng `BUILDER_VERSION` thêm `+1`** trong `app/configs/strategy_constants.py` (hiện tại `BUILDER_VERSION = 30`) để bộ cache incremental của pipeline Tuning tự động rebuild dataset sạch từ đầu (tránh trộn ứng viên phiên bản cũ với phiên bản mới).

---

## 7. CƠ CHẾ VẬN HÀNH MAP PLAN `1H` IN-PROCESS, 2 SCHEDULED AUTOMATIONS & BỘ NHỚ XUYÊN PHIÊN

Hệ thống vận hành và 2 tiến trình tự động hóa định kỳ giao tiếp với nhau thông qua file trạng thái nguyên tử **`data/routine_context_state.json`** (do `app/routine_state.py` cập nhật):

1. **Routine 1 — Tin Đỏ `today_events.json`, Kiểm toán Parity 24h & Tinh chỉnh Tham số SMC Hàng Ngày (`04:00 GMT+7` | `prompts/smc_param_tuning_prompt.md`):**
   - Bước 1 chạy `.venv\Scripts\python.exe scripts/tuning_run.py --days 14 --no-purge` (đồng bộ nến mới nhất & sinh báo cáo tuning); Bước 2 dùng `search_web` làm mới `data/today_events.json` (`48–72h`) và chạy `.venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json`; Bước 3 chạy `.venv\Scripts\python.exe tools/parity_drift_audit.py --run-backtest --since-vn "<ngày hôm trước> 04:00"` (**trước khi** đổi tham số mới) để kiểm toán `Backtest ↔ Live/Paper` 24h qua trên cả 25 kho SQLite.
   - **Tại sao bắt buộc có `--no-purge`?** Để không xóa kho Parquet Tick 90 ngày (`data/parquet_ticks/`) phục vụ `Backtest True Live-Parity`.
   - **Cửa sổ kép thông minh:** `14 ngày` cho 6 luồng lõi và 8 luồng chuyên biệt khung nhanh (`3m/5m/9m`: `X2, X4, X6, B3, B7, T1, O1, O2`, yêu cầu độ phủ `>= 9.0d` giao dịch); tự động mở rộng lên **`28 ngày`** cho 10 luồng chuyên biệt khung `15m` (`X3, X7, X8, B2, B4, B5, B6, E2, E3, G2`, yêu cầu độ phủ `>= 17.1d`).
   - **Chỉ 5 tham số tín hiệu được phép tự động vi chỉnh:** `--displacement`, `--max-penetration`, `--min-wick-ratio`, `--eqh-tolerance`, `--swing-left`. (Khóa cứng Timeframe, R:R, SL/TP bounds, RSI thresholds và chế độ Paper/Live).
   - **Chống Overfit đa tầng:** Phải vượt đồng thời **7 cổng cứng (`TUNING_RULES`) + Chặn `CREEPING_SL_ALERT` + Holdout OOS 30% (`oos_n >= 2` không suy giảm)** + **Phân lập Cooldown 3 ngày** trong `data/tuning/param_changes.jsonl` (`(SYMBOL, param)` cho luồng lõi; `(SYMBOL:FLOW_ID, param)` độc lập cho từng luồng chuyên biệt).

2. **Tầng In-Process 1H Map Plan (`XX:00:05 UTC` trong `app/main.py` & `app/plan_api.py`):**
   - WebApp tự động đồng bộ nến `15m + 5s` và tự rebuild `data/daily_liquidity_map.json` + Lịch Tin Đỏ ForexFactory mỗi giờ tại `XX:00:05 UTC`, bảo toàn mọi sự kiện chưa hết hạn trong `data/today_events.json` và `100%` các mốc ghim thủ công (`manual=True`) từ Web UI.
   - **Bất biến:** Tuyệt đối không tự gõ/đoán mức giá cản bằng tay; mọi mốc giá do `scripts/build_daily_liquidity_map.py` trích xuất toán học từ OHLCV.

3. **Routine 2 — Kiểm toán Sức khỏe Chiến lược Hàng Tháng (`09:00 GMT+7` ngày `01` | `prompts/monthly_strategy_audit_prompt.md`):**
   - Lệnh chuẩn: `.venv\Scripts\python.exe scripts/monthly_strategy_audit.py --days 30`
   - **Bất biến `100% Read-Only`:** Mở toàn bộ SQLite bằng URI `?mode=ro`, tuyệt đối không sửa code hay đổi cấu hình; xuất bảng điểm thăng/hạ hạng `Paper ⇄ Live` (Mục 2B), hiệu quả `Trap Shield Scorecard` (Mục 4) và hiệu chuẩn biến động `ATR_15m 30d` (Mục 6) để chủ tài khoản phê duyệt.

---

## 8. QUY TẮC KIỂM THỬ TOÀN DIỆN & VẬN HÀNH TRÊN WINDOWS POWERSHELL

### 8.1 Luật Sắt Khi Viết & Chạy Kiểm Thử (`AGENTS.md` Mục 4)
- ✅ **KIỂM THỬ VÉT CẠN MỌI NGÓC NGÁCH — KHÔNG ÁP TRẦN THỜI GIAN `5s / 10s`:** Tuyệt đối không cắt bớt kịch bản kiểm thử hay dừng test sớm vì muốn chạy nhanh. Unit test bắt buộc phải kiểm tra đầy đủ luồng chính, giá trị biên (`boundary`), chuyển tiếp trạng thái, dữ liệu rỗng/lỗi (`fail-closed`), tính đối xứng `BUY ↔ SELL`, chống `look-ahead`, cô lập 24 luồng / 7 mã và đồng bộ `1:1 Live ↔ Paper ↔ Backtest` — không để lọt bất kỳ bug hay logic sai nào. Mọi nhánh logic mới và mọi bug vừa vá đều phải có unit/regression test khóa chặt.
- ✅ **PHẠM VI CHẠY TEST CHỐNG HỒI QUY CHÉO:**
  - Chạy **đầy đủ tất cả các file unit test liên quan** tới module vừa sửa theo bảng ánh xạ dưới đây.
  - Khi sửa **module lõi hoặc cấu hình dùng chung** (`app/configs/*`, `app/smc_strategy.py`, `app/smc_risk.py`, `app/smc_auto.py`, `app/experimental_flows.py`, `app/live_trading.py`, `app/paper_store.py`, `app/liquidity_context.py`, `scripts/backtest_live_parity.py`...), **bắt buộc chạy toàn bộ các file test phụ thuộc hoặc quét full test suite**: `.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"`.
  - *(Ngoại lệ vận hành: 2 Scheduled Automations định kỳ trong `prompts/` giữ nguyên quy tắc gọn nhẹ, không tự ý quét full test suite trong ca chạy tự động).*

| Module vừa chỉnh sửa | Lệnh Unit Test Chính Tương Ứng (Chạy Kèm Các Test Liên Quan / Full Suite Khi Đụng Logic Dùng Chung) |
| :--- | :--- |
| `app/notifier.py` | `.venv\Scripts\python.exe -m unittest tests/test_notifier.py` |
| `app/smc_strategy.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py` |
| `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py` |
| `app/smc_risk.py` (hoặc SL/TP/Risk trong `app/smc_auto.py`) | `.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py` |
| `app/smc_data_quality.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_data_quality.py` |
| `app/liquidity.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity.py` |
| `app/indicators.py` | `.venv\Scripts\python.exe -m unittest tests/test_indicators.py` |
| `app/paper_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_trading.py` |
| `app/paper_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_store.py` |
| `app/ohlcv_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_ohlcv_store.py` |
| `app/smc_auto.py`, `app/experimental_flows.py`, `app/execution_mode.py` | `.venv\Scripts\python.exe -m unittest tests/test_symbol_isolation.py` |
| `app/bridge_api.py`, `app/plan_api.py`, `app/econ_calendar.py` | `.venv\Scripts\python.exe -m unittest tests/test_bridge_and_calendar.py` |
| `app/live_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_live_trading.py` |
| `app/tuning_journal.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_journal.py` |
| `scripts/tuning_*.py`, `scripts/update_smc_params.py`, `app/routine_state.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py` |
| `scripts/portfolio_replay.py`, `scripts/backtest_live_parity.py` | `.venv\Scripts\python.exe -m unittest tests/test_portfolio_replay.py` |
| `app/static/js/*.js` | `node --check app/static/js/xau_app.js` và `node --check app/static/js/app.js` |

### 8.2 Lưu ý Môi trường Windows PowerShell & Khởi động/Kiểm tra Live Server
- Môi trường shell là **Windows PowerShell 5.1**: **không dùng `&&` hoặc `||`** kiểu bash (dùng `;` và kiểm tra `$LASTEXITCODE`), luôn gọi Python qua `.venv\Scripts\python.exe`.
- Khi khởi động WebApp Server để người dùng truy cập trình duyệt và kết nối MT5 Terminal thật:
  ```powershell
  .venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
  ```
- **Checklist nghiệm thu nhanh trạng thái Server sau mỗi lần Restart:**
  1. Kiểm tra `/api/paper/auto/status?symbol=<SYM>` trên cả 7 mã `LIVE_SYMBOLS`: các mã có luồng lõi active phải ở `mode="running"` và `entry_block_reason=None`; `EURUSDc` có `L1=OFF, L2=PAPER`; `USDJPYc` có `L1=LIVE, L2=OFF`; `USTECc` & `USOILc` có `mode="off", L1=OFF, L2=OFF`.
  2. Kiểm tra `/api/paper/experimental-flows`: đủ `9` luồng chuyên biệt, không có luồng nào rơi vào `effective_mode="BLOCKED"`, và mọi luồng `LIVE` đều có `constants.news_blackout == True`.
  3. Tổng cộng toàn hệ thống đạt đúng **`17` luồng active (`13 LIVE + 4 PAPER`, `0 BLOCKED`)**.

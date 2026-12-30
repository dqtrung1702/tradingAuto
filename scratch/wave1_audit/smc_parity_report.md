# Báo cáo Kiểm toán Sâu Chiến lược SMC, Quản trị Rủi ro, Vòng đời Lệnh & Đồng bộ `Live ↔ Backtest 1:1` (Wave 1 Audit — 34 Luồng SSOT)

- **Ngày kiểm toán:** `2026-12-29` (`2026-12-28T19:32:39Z`)
- **Chế độ kiểm toán:** `100% Read-Only` đối với `app/`, `scripts/`, `tools/`, `tests/`, `configs/`, `data/*.sqlite3`
- **Bằng chứng Parity 7 ngày:**
  - `scratch/wave1_audit/parity_7d.md`
  - `scratch/wave1_audit/parity_7d.json`
  - Run Manifest: `scratch/parity_audits/run_20261228T193236Z_f7364c51.json` (`config_hash_match = true`, `runtime_config_hash = 64c97c6c09de541d7a0b1ce5e4576f87574b4932c1a2905a256e8c45cd20a523`, `storage_collisions = 0`)

---

## 1. Tổng hợp & Giải phẫu Kiểm toán Parity Thực tế 7 Ngày (`2026-12-21T19:28Z → 2026-12-28T19:32Z`)

### 1.1. Bảng tổng hợp 5 nhóm phân loại (`54` lệnh BT | `48` lệnh DB | `45` cặp khớp | `57` sự kiện)

| Nhóm phân loại | Số lượng | Tỷ trọng | Đánh giá nhân quả |
| :--- | :---: | :---: | :--- |
| `MATCHED_CLEAN` | **32** | 56.1% | Khớp 1:1 tín hiệu, hướng, kết cục thoát lệnh và `\|r_db - r_bt\| <= 0.15R`. |
| `EXECUTION_COST_DRIFT` | **7** | 12.3% | `6/7` do trượt khớp/spread thực tế trên `BTCUSDc` (biên SL hẹp hoặc biến động mạnh lúc cắn SL); `1/7` (`B7 #190838668`) do người dùng tự kéo rộng SL/TP thủ công trên MT5 sau khi khớp (`SL: 48541.49 -> 48783.33`). `B8 #171947014` (`dt=+60.9s`) do đổi khung `5m -> 3m`. |
| `LIFECYCLE_DRIFT` | **6** | 10.5% | Đã truy vết 100% nguyên nhân gốc từng lệnh (xem Bảng 1.2 bên dưới): gồm `2` lệnh đóng tay (`MANUAL vs OPEN`), `2` lệnh mở trước khi đổi `tp_mode` sang `tiered_clear_path_dol` (`B4 #178366671`, `B2 #183744137` — kèm **bug phân loại BE bị trượt âm thành `SL`**), `1` lệnh người dùng tự kéo TP xa hơn trên MT5 (`B4 #189465545`), và `1` lệnh `T1 #6af15e9f` chênh `0.50` điểm qua ranh giới đóng nến `5m` ở mốc `85% TP`. |
| `BT_ONLY_DATA_OR_GATE` | **11** | 19.3% | Giải thích hợp lệ 100%: đổi cấu hình/khung thời gian sau thời điểm tín hiệu (`B2, B5, B7, B11, X10, X11`) hoặc đứt quãng tick MT5 `tick_gap > 120s` (`X3, B7` ngày `24/12` gap `26,259s`). |
| `LOGIC_PARITY_ALERT` | **1** | 1.8% | **`B10` (`DB_ONLY_UNEXPLAINED` — `SELL @ 45568.54` lúc `2026-12-22T05:00:03Z`)**: **Cảnh báo giả (False-Positive)** do bug bộ lọc chứng cứ lịch sử trong `tools/parity_drift_audit.py:1399-1402` bỏ sót bản ghi `param_changes.jsonl` đổi `min_opposing_htf_ob_room_r: null -> 1.0` ngày `2026-12-25T07:32:53Z` (xem **F-03**). |

### 1.2. Truy vết pháp y (Forensic Root-Cause) toàn bộ `1 LOGIC_PARITY_ALERT` & `6 LIFECYCLE_DRIFT`

| Flow & Ticket/ID | Phân loại | DB vs BT | Bằng chứng Log / Journal / Ledger & Nguyên nhân nhân quả gốc |
| :--- | :--- | :--- | :--- |
| **`B10`**<br>`3705206b-...`<br>`2026-12-22 05:00Z` | `LOGIC_PARITY_ALERT`<br>(`DB_ONLY_UNEXPLAINED`) | DB: `TP (+1.41R)`<br>BT: *(không vào)* | Snapshot `research_journal.jsonl` (`rj_20261223T231959Z_ec8965`) và `data/tuning/param_changes.jsonl:28` chứng minh tại `22/12 05:00Z`, SQLite runtime của `B10` có `min_opposing_htf_ob_room_r = null`. Đến `25/12 07:32:53Z` (9 giờ trước khi `config_ledger.jsonl` ra đời lúc `25/12 16:31Z`), `B10` mới được đồng bộ lên `min_opposing_htf_ob_room_r = 1.0`. Backtest ngày `28/12` chạy cấu hình mới (`1.0R`) nên chặn lệnh này; còn `tools/parity_drift_audit.py:1400` bỏ qua mọi dòng `param_changes.jsonl` không chứa `"_tf"` hoặc `"live_mode"`, dẫn tới báo động giả `DB_ONLY_UNEXPLAINED`. |
| **`B2`**<br>`#183744137`<br>`2026-12-25 08:00Z` | `LIFECYCLE_DRIFT`<br>(`SL_VS_TRAIL`) | DB: `SL (-0.01R)`<br>BT: `TRAIL (+1.01R)` | **Hai nguyên nhân chồng lấp:**<br>1. `live_journal.jsonl` ghi lúc khớp `08:00Z`: `Entry=49857.71, TP=50891.46` (`legacy_rr`, mốc `85% TP = 50736.4`). Ngày `28/12 07:55:59Z`, `B2` đổi sang `tiered_clear_path_dol` nên BT đặt `TP=50790.40` (`85% TP = 50644.4`). Giá đạt đỉnh trong khoảng `[50649, 50736]` nên BT kích hoạt `Part50% + Ext1`, còn Live chỉ kích hoạt `BE +1.2R` (`SL -> 49882.71` lúc `17:35:45 VN`).<br>2. **Bug code thực sự (`F-04`)**: Lúc `20:01:15 VN`, giá giật trượt qua `SL hòa vốn 49882.71`, khớp ở `49852.88` (`PnL = -0.0087 USD = -0.0074R`). Hàm `classify_close_outcome` (`app/smc_risk.py:502`) thấy `pnl_val < 0` liền gán nhãn **`SL`** thay vì **`BE`**, lệch với `backtest_live_parity.py:1001` (`elif be_done: out_lbl = "BE"`). |
| **`B4`**<br>`#178366671`<br>`2026-12-23 14:30Z` | `LIFECYCLE_DRIFT`<br>(`BE_VS_TRAIL`) | DB: `BE (+0.05R)`<br>BT: `TRAIL (+0.80R)` | Mở trước thời điểm `B4` nâng cấp `tp_mode: legacy_rr -> tiered_clear_path_dol` (`28/12 07:56:00Z`). Live đặt `TP=45904.23` (`legacy_rr`), chỉ chạm `+1.2R BE` (`46660.82`); BT dùng `tiered_clear_path_dol` kéo `TP` gần hơn về `46078.10`, chạm `85% TP @ 46167.2` và chốt `Part50% + Ext1`. |
| **`B4`**<br>`#189465545`<br>`2026-12-28 02:00Z` | `LIFECYCLE_DRIFT`<br>(`BE_VS_TRAIL`) | DB: `BE (+0.03R)`<br>BT: `TRAIL (+1.02R)` | `live_journal.jsonl` chứng minh lúc khớp `02:00:02Z`, Live đặt `TP=47579.07` (**khớp 1:1** với BT `47581.17`). Sau đó trên MT5, `TP` bị kéo tay xa xuống `47427.25` (không có log `Ext1` trong `app.log`), làm mốc `85% TP` hạ từ `47758` xuống `47629`. Giá giảm tới `47754.5` (vừa đủ kích hoạt `Part50%` ở BT nhưng chưa tới `47629` ở Live), rồi hồi lên cắn `BE` `48749.42`. |
| **`T1`**<br>`6af15e9f-...`<br>`2026-12-22 08:45Z` | `LIFECYCLE_DRIFT`<br>(`TRAIL_VS_TP`) | DB: `TRAIL (+0.95R)`<br>BT: `TP (+1.35R)` | Chênh `0.50` điểm giá vào (`DB 27640.45` vs `BT 27639.95`, `0.013R`) làm mốc `85% TP` chênh giữa `27683.56` (BT) và `27684.06` (DB) đúng ranh giới đóng nến xung lực `5min` (hoặc khác khung `frame_15m` trước bản nâng cấp `trigger_tf` momentum): BT kích hoạt `DefLock38%` rồi cán `TP@27691.25`, trong khi Paper kích hoạt `Part50% + Ext1` (`TP -> 27725.95`) rồi hồi về cắn `SL` kéo `27676.36`. |
| **`X10`** `#192258494` & **`O1`** `85e1f014-...` | `LIFECYCLE_DRIFT`<br>(`MANUAL_VS_OPEN`) | DB: `MANUAL`<br>BT: `OPEN` | Người vận hành chủ động đóng tay lúc `2026-12-28T19:08Z` trên MT5/UI trong khi vị thế trên Backtest vẫn đang mở (`OPEN`). Không phải lỗi logic. |

---

## 2. Danh mục Tổng hợp Toàn bộ Phát hiện Kiểm toán

> **Quy ước phân loại:**
> - **`BUG_CODE_OR_PARITY`**: Lỗi code, lệch đồng bộ `Runtime ↔ Backtest`, lỗi đơn vị/làm tròn tick, dead code, lỗi phân loại vòng đời hoặc lỗi công cụ kiểm toán/báo cáo — cần vá code + khóa bằng unit test (riêng **F-01** và **F-02** do sửa trực tiếp vào hàm phát hiện thanh khoản lõi nên cần chạy kèm 1 lượt backtest kiểm chứng tác động trên các luồng Liquidity trước khi đẩy lên Live).
> - **`WEAK_STRATEGY_NEEDS_BACKTEST`**: Điểm yếu ngữ nghĩa SMC, điểm mù chuyển tiếp hoặc hành vi biên của chiến lược — **CẤM sửa trực tiếp vào `app/`**, bắt buộc qua quy trình `Backtest-first` + 5 cổng chống overfit trong `scratch/` (`AGENTS.md` Mục 2).

| Mã | Mức độ | Phân loại | Module & `file:dòng` | Tóm tắt phát hiện |
| :---: | :---: | :---: | :--- | :--- |
| **F-01** | `BLOCKER` | `BUG_CODE_OR_PARITY`<br>*(cần chạy BT kiểm chứng khi vá)* | `app/smc_strategy.py:1280-1305, 1366-1372, 1517-1539` | `find_liquidity_pools` chỉ kiểm tra `_is_intact_since` trên `prior_bars` của `frame_trigger` (`15h–25h`), bỏ qua `close` của `macro_frame` (`4h`) và `setup_frame` (`1h`), làm "hồi sinh" các đỉnh/đáy & `EQH/EQL` `1H/4H` đã bị thân nến phá vỡ hoàn toàn từ nhiều ngày trước. |
| **F-02** | `MAJOR` | `BUG_CODE_OR_PARITY`<br>*(cần chạy BT kiểm chứng khi vá)* | `app/liquidity_context.py:242-248` | `_prepare_htf_intact_arrays` cắt bỏ nến cuối `closes[:-1]` của `htf_frame`, dù mọi caller ở cả Runtime lẫn Backtest đều truyền `htf_frame` chỉ gồm nến **đã đóng**, làm bỏ sót cú phá vỡ `PDH/PDL/PWH/PWL/PMH/PML` bằng thân nến ở cây `1H` vừa đóng. |
| **F-03** | `MAJOR` | `BUG_CODE_OR_PARITY` | `tools/parity_drift_audit.py:1399-1474, 1632-1695` | `_load_provable_timeframe_evidence` bỏ qua mọi dòng đổi tham số chiến lược không phải `_tf`/`live_mode` trong `param_changes.jsonl`, gây cảnh báo giả `LOGIC_PARITY_ALERT` (`DB_ONLY_UNEXPLAINED`) trên `B10` và có nguy cơ khóa oan `PARITY_LOCKED`. |
| **F-04** | `MAJOR` | `BUG_CODE_OR_PARITY` | `app/smc_risk.py:501-514`<br>`scripts/backtest_live_parity.py:999-1003`<br>`app/experimental_flows.py:3877, 4197` | Lệnh đã dời SL về `Break-Even` (`stop_loss` đã vượt qua `entry_price`) nhưng bị trượt giá âm nhẹ (`-0.0074R` như `B2 #183744137`) bị `classify_close_outcome` gán thành `"stop_loss"` (`SL`) thay vì `"break_even"` (`BE`), gây lệch `LIFECYCLE_DRIFT`, thổi phồng `SL%` và kích hoạt nhầm cooldown `4h/12h` ở Live mà Backtest không kích hoạt. |
| **F-05** | `MAJOR` | `BUG_CODE_OR_PARITY` | `data/tuning/monthly_audit_summary.json:180-189, 250`<br>`app/experimental_flows.py:2651, 2764-2775`<br>`app/smc_strategy.py:1945-2003` | Giải mã cảnh báo `SHIELD_OVERFILTER_CHECK — XAUUSDc`: (1) `71/78` sự kiện là dữ liệu test `TRAP_TEST` rò rỉ trong bản chụp cũ `23/12`; (2) `ExperimentalFlowRunner` ghi log `antitrap_shield` thiếu `trap_code/entry/stop/sl_dist` khiến `monthly_strategy_audit.py` mù hoàn toàn với `X1/B1/G1`; (3) nhánh `fvg_inducement_under_ob` trong `smc_strategy.py` là `100% dead code`, trong khi dòng `2651` lại xóa cứng mọi FVG độc lập trên `B1/G1`. |
| **F-06** | `MAJOR` | `BUG_CODE_OR_PARITY` | `scripts/backtest_live_parity.py:745-765, 2589`<br>`app/experimental_flows.py:4450-4515` | Lệch đồng bộ `1:1` trong `tp_mode="tiered_clear_path_dol"`: (1) Backtest không gọi `_snap_dec(symbol, dol_res.target)` theo `tick_size` (để nguyên 6 chữ số thập phân, dễ hụt TP sub-tick so với MT5/Paper); (2) lệch ngưỡng tối thiểu `macro_df < 25` nến và độ dài cắt `setup_df` (`120` vs `300` nến, làm lệch nhẹ `EMA21` cho magnet `range_eq_ema21`). |
| **F-07** | `MAJOR` | `BUG_CODE_OR_PARITY` | `app/liquidity_context.py:216-218`<br>`app/configs/risk_profiles.py:276-285, 303-315, 349`<br>`scripts/backtest_live_parity.py:1267-1279` | Lỗi biên `Dynamic Rolling ATR_15m`: (1) Khi giá lệch mạnh khỏi `map_px` (`>1.80x` hoặc `<0.55x`), `atr_15m_med=None` vô tình tắt luôn cả `0.75 * px_ratio` lẫn sàn bảo vệ `% giá` (`pct_floor = 0.0`); (2) Deadband `±10%` có bước nhảy gián đoạn `10%` (`1.0000 -> 1.1001`) kết hợp việc Runtime đọc Map theo giờ còn Backtest tính lại mỗi nến `15m` gây rủi ro lệch biên `10%` quanh ngưỡng `0.90 / 1.10`; (3) `dyn_b["be_offset"]` được nhân `scale` nhưng không nơi nào sử dụng. |
| **F-08** | `MINOR` | `BUG_CODE_OR_PARITY` | `app/experimental_flows.py:1750-1754, 4525`<br>`app/paper_api.py:503-526, 837` | `ExperimentalFlowRunner` mở lệnh Paper cô lập không truyền `origin=origin_tag` (mặc định lưu `"auto_smc"`), và `runner.service` không gắn cấu hình luồng nên các luồng core-slot (`X1, B1, G1, J1, X5, E1`) khi chạy Paper có thể đọc nhầm `trigger_tf` cũ từ bảng di sản `paper_symbol_auto_state` khi chấm momentum `85% TP`. |
| **F-09** | `MINOR` | `BUG_CODE_OR_PARITY` | `app/experimental_flows.py:4289-4290, 4382-4386`<br>`scripts/backtest_live_parity.py:137-166, 1998` | `ExperimentalFlowRunner` kiểm tra `is_in_dead_rollover` và `opposing_htf_ob_room` bằng giờ tick `quote_utc` thay vì `bar_close_utc` (`cd_ref_utc`) như `smc_auto.py` và `backtest_live_parity.py` (có thể lệch tại biên `00:30:00 UTC` khi tick trễ `< 45s`). |
| **F-10** | `MINOR` | `BUG_CODE_OR_PARITY` | `scripts/backtest_live_parity.py:4103, 4340, 5650-5710`<br>`tools/parity_drift_audit.py:2002` | Backtest `--seed-carry-from-db` và `parity_drift_audit.py` chưa nạp trạng thái cooldown SL `12h` đầu kỳ từ SQLite cho `B10` (`same_side_sl_cooldown_hours=12.0`) và `B6` (`failed_pool_cooldown_hours=12.0`). |
| **S-01** | `MAJOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/smc_strategy.py:617-627, 648-675, 733-741` | Luồng mới **`X11` (`silver_bullet`)** (và fallback `X10`): (1) `check_silver_bullet_killzone` dùng `<=` ở cả 2 đầu trên `bar_close_utc`, nhận nhầm nến `02:55–03:00 NY` và `09:25–09:30 NY` (diễn ra 100% trước giờ mở Killzone/chứng khoán Mỹ, thành 95 phút = 19 nến thay vì 90 phút = 18 nến); (2) Fallback quét swing `setup_frame.tail(48)` không kiểm tra swing đó đã bị thân nến phá vỡ từ trước hay chưa. |
| **S-02** | `MAJOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/smc_strategy.py:812-907`<br>`app/experimental_flows.py:2513-2523`<br>`scripts/backtest_live_parity.py:2605-2610` | Luồng mới **`B12` (`ote_confluence`)** (và cụm `detect_poi_zones_by_kind`): (1) So sánh `z_ready <= bar_open` thay vì `bar_close` làm trễ 1 nến trigger `5m` khi `setup_tf=15m` vừa đóng cùng thời điểm; (2) Khi POI chỉ mấp mé ngoài OTE trong biên `0.05 ATR` (`ov_hi <= ov_lo`), vùng vào lệnh bung rộng ra toàn bộ hộp `[0.618, 0.79]` thay vì neo sát POI, và 1 POI có thể sinh 2 zone trùng `formed_at` qua 2 con sóng `valid_legs`. |
| **S-03** | `MAJOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/experimental_flows.py:3583, 3601`<br>`scripts/backtest_live_parity.py:4018, 4035`<br>`configs/flows_seed.json` (`B5`) | **`B5` (`swing_sweep_div`, `allow_double_sweep=False`)** vi phạm `AGENTS.md` 2.1.2 & 2.1.3: dùng một râu nến chọc nhẹ (`mid_l < pl` nhưng thân đóng trong vùng) để hủy vĩnh viễn swing cũ khi swing mới chưa đủ `swing_left` nến xác nhận, tạo điểm mù mất mô hình *Double-Sweep / Inducement*; đồng thời `p_end = i - (sw + 1)` bỏ sót 1 nến `i - sw - 1` đã đủ xác nhận. |
| **S-04** | `MINOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/experimental_flows.py:362-371` | **`B10` (`range_mean_reversion`, `require_sweep_confirm=True`)** hardcode `left=2, right=2` thay vì `cfg.swing_left` (`3`) và chỉ kiểm tra `hi_sw[-1]` / `lo_sw[-1]` mà không xét mốc swing đó còn nguyên vẹn (chưa bị thân nến phá vỡ) hay chưa. |
| **S-05** | `MINOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/smc_strategy.py:539-555` | **`X9` / `B11` (`find_unicorn_zones`)** ghép Breaker với bất kỳ FVG nào chồng lấp trong toàn bộ 300 nến mà không ràng buộc FVG phải thuộc chính nhịp phá vỡ tạo Breaker, làm `max(br.formed_at, ov.formed_at)` có thể gia hạn TTL cho Breaker cũ. |
| **S-06** | `MINOR` | `WEAK_STRATEGY_NEEDS_BACKTEST` | `app/experimental_flows.py:2257, 2270`<br>`scripts/backtest_live_parity.py:694, 709` | `US_SESSION_HOURS_UTC` (`14..21`) lấy giờ `bar_open` thay vì `bar_close` (lệnh khớp đúng `14:00 UTC` trên nến `15m/30m` không được nhân `1.25x` trần SL phiên Mỹ); neo `50% CE` trên vùng POI quá rộng kết hợp `buffer_atr_mult=0.5` có thể đặt SL thô nằm lọt bên trong biên xa của POI nếu không chạm `sl_min_dist`. |

---

## 3. Phân tích Chi tiết Từng Phát hiện, Nguyên nhân Gốc & Đề xuất Xử lý

### 3.1. Nhóm `BUG_CODE_OR_PARITY` (Lỗi code, Parity, Vòng đời & Công cụ Kiểm toán)

#### [F-01] `BLOCKER` — "Hồi sinh" mốc thanh khoản `1H`/`4H` đã bị thân nến phá vỡ trong `find_liquidity_pools`
- **Vị trí:** `app/smc_strategy.py:1280-1305` (`_is_intact_since`), `1366-1372` (`macro`/`setup` `EQH/EQL`), `1517-1539` (`macro`/`setup` `Swing High/Low`).
- **Nguyên nhân nhân quả:**
  - Hàm `_is_intact_since` chỉ kiểm tra mảng `p_closes = prior_bars["close"]` của **`frame_trigger`** (`300` nến = `15 giờ` trên khung `3min` của `X6/B8`, hoặc `25 giờ` trên khung `5min` của `X2/B7/O2`).
  - Trong khi đó, `recent_macro` (`80` nến `4h` = `13.3 ngày`) và `recent_setup` (`120` nến `1h` = `5 ngày`) trải dài nhiều ngày trước thời điểm bắt đầu của `p_times_ns`.
  - Ở dòng `1350` (`f_closes = f["close"].to_numpy(...) if not f_has_dt else np.empty(0)`) và dòng `1525`, khi DataFrame có cột `"datetime"` (100% trường hợp chạy thực tế và backtest), code **bỏ qua hoàn toàn việc kiểm tra các cây nến `1H`/`4H` đóng cửa sau swing đó (`f["close"][s.index + 1:]`)**, mà chỉ gọi `_is_intact_since`.
  - **Hệ quả:** Giả sử đỉnh `4H Swing High` tại `3000` hình thành cách đây 8 ngày, đã bị sóng tăng phá vỡ bằng thân nến lên `3060` cách đây 4 ngày, rồi hôm qua giá giảm về `2985` và đi ngang dưới `3000` suốt 25 giờ qua. Vì `p_closes` (25 giờ gần nhất của `5m`) đều `< 3000`, `_is_intact_since` trả về **`True`** — biến một đỉnh cũ đã chết từ 4 ngày trước thành `Macro Swing High` / `Major EQH` "còn nguyên vẹn" cho cả điểm vào lệnh (`X2, X3, X5, X6, B6, B7, B8, E1, E2, E3, G2, O2`) lẫn đích chốt lời `select_tiered_clear_path_dol_target`!
- **Hướng xử lý:**
  - Kiểm tra tính nguyên vẹn hai tầng: (1) mọi thân nến đóng trên chính khung nguồn `f["close"][s.index + 1:]` (hoặc `cluster[0].index + 1:`) chưa phá qua `price ± tol_val`, **VÀ** (2) `_is_intact_since` trên các nến `frame_trigger` mới hơn cây nến cuối của khung nguồn.
  - **Lưu ý quy trình `AGENTS.md`:** Dù đây là bug logic rõ ràng (không lệch parity vì cả Runtime và Backtest gọi chung `find_liquidity_pools`), việc sửa sẽ làm thay đổi tập tín hiệu lịch sử của các luồng Liquidity & Tiered DOL — bắt buộc chạy Backtest A/B trong `scratch/` để xác nhận hiệu quả trên toàn bộ luồng liên quan trước khi áp vào `app/smc_strategy.py`.

#### [F-02] `MAJOR` — `_prepare_htf_intact_arrays` cắt nhầm nến `setup_df` đã đóng gần nhất (`[:-1]`)
- **Vị trí:** `app/liquidity_context.py:242-248`.
- **Nguyên nhân nhân quả:**
  - `closes = htf_frame["close"].to_numpy(dtype=float)[:-1]` bỏ đi phần tử cuối vì giả định `htf_frame` có chứa cây nến đang chạy chưa đóng.
  - Thực tế, tất cả các điểm gọi từ `app/experimental_flows.py` (`setup_df` từ `_closed_frame`), `app/smc_auto.py` (`setup_df` đã lọc `closed`), `app/live_trading.py:243` (`closed_only`), `app/paper_api.py:596` (`closed_only`) và `scripts/backtest_live_parity.py` (`s_sub = s_df.iloc[:idx_s]`) đều **chỉ truyền các nến đã đóng 100%**.
  - Việc cắt `[:-1]` làm mù cây nến `1H` vừa đóng xong: nếu chính cây `1H` vừa đóng đã phá vỡ `PDH/PDL/PWH/PWL/PMH/PML` bằng thân nến, các hàm không đi qua `find_liquidity_pools` như `check_htf_wall_room_gate` (`app/liquidity_context.py:848`), `adjust_tp_for_htf_barriers` (`app/liquidity_context.py:788`) và `_opposing_htf_levels` (chặn `Momentum TP Extension`) vẫn tưởng bức tường đó chưa vỡ.
- **Hướng xử lý:**
  - Kiểm tra xem `htf_frame` có chứa bất kỳ nến chưa đóng nào không (nếu có `at_utc` hoặc tất cả caller đều truyền closed bars, thêm tham số `assume_closed: bool = True` hoặc lọc theo `dt + tf_delta <= at_utc` thay vì cắt mù `[:-1]`), và kiểm chứng A/B trên Backtest trước khi sửa.

#### [F-03] `MAJOR` — Cảnh báo giả `LOGIC_PARITY_ALERT` (`B10`) do `parity_drift_audit.py` bỏ sót đổi tham số trong `param_changes.jsonl`
- **Vị trí:** `tools/parity_drift_audit.py:1399-1474` (`_load_provable_timeframe_evidence`), `1632-1695` (`_check_provable_db_only_migration_at_msc`).
- **Nguyên nhân nhân quả:**
  - Vòng lặp đọc `data/tuning/param_changes.jsonl` tại dòng `1400` có điều kiện lọc sớm: `if "_tf" not in line and "live_mode" not in line: continue`.
  - Mọi thay đổi tham số chiến lược khác (`min_opposing_htf_ob_room_r`, `displacement_mult`, `swing_left`, `max_mss_body_atr`...) chỉ được đọc từ `data/tuning/config_ledger.jsonl`.
  - Vì `config_ledger.jsonl` mới bắt đầu ghi từ `2026-12-25T16:31:29Z`, thay đổi `B10` `min_opposing_htf_ob_room_r: null -> 1.0` lúc `2026-12-25T07:32:53Z` (nằm ở `param_changes.jsonl:28`) bị bỏ qua hoàn toàn, khiến lệnh `B10 SELL @ 45568.54` ngày `22/12` bị gắn cờ đỏ `LOGIC_PARITY_ALERT` (`DB_ONLY_UNEXPLAINED`).
- **Hướng xử lý (vá ngay + unit test trong `tests/test_parity_drift_audit.py`):**
  - Mở rộng `_load_provable_timeframe_evidence` nạp cả các bản ghi thay đổi tham số chiến lược (`param not in NON_STRATEGY_PARAMS` và `old != new`) từ `param_changes.jsonl` vào `config_migrations_by_flow` khi chưa có bản ghi tương đương trong `config_ledger.jsonl`.

#### [F-04] `MAJOR` — Trượt giá âm trên SL Hòa vốn (`Break-Even`) bị phân loại nhầm thành thua `SL` và kích hoạt lệch Cooldown `4h/12h`
- **Vị trí:** `app/smc_risk.py:501-514` (`classify_close_outcome`), `app/experimental_flows.py:3877, 4197`, đối chiếu `scripts/backtest_live_parity.py:999-1003`.
- **Nguyên nhân nhân quả:**
  - Khi vị thế đã chạm `+1.2R` và dời `stop_loss` vượt qua `entry_price` (`BUY: sl > entry`, `SELL: sl < entry`, ví dụ `B2 #183744137`: `entry=49857.71 -> sl=49882.71`), một nhịp giật tick qua mức `sl` có thể khớp ở `49852.88` (`realized_pnl = -0.0087 USD < 0`, `-0.0074R`).
  - `classify_close_outcome` kiểm tra `if pnl_val < 0: return "stop_loss"` **trước khi** xét vị trí của `stop_loss` so với `entry_price`. Ngược lại, `scripts/backtest_live_parity.py:1001` kiểm tra `elif be_done: out_lbl = "BE"` bất kể `total_r` âm nhẹ do trượt tick.
  - Ngoài việc gây `LIFECYCLE_DRIFT` (`SL_VS_BE` / `SL_VS_TRAIL`) và tính oan lệnh hòa vốn vào tỷ lệ `SL%` của `sl_drift.py`, lỗi này còn tạo **lệch tín hiệu trực tiếp giữa Live và Backtest**: ở `app/experimental_flows.py:3877` (`B6` `failed_pool_cooldown_hours=12h`), `4197` (`B10` `same_side_sl_cooldown_hours=12h`) và `4176` (`BTC` `4h` cooldown), Runtime kiểm tra `realized_pnl < 0 and "stop_loss" in reason` (bật khóa 4h–12h!), trong khi Backtest kiểm tra `sim["outcome"] == "SL"` (không bật khóa vì `outcome == "BE"`!).
- **Hướng xử lý (vá ngay + unit test trong `tests/test_smc_risk.py` & `tests/test_parity_drift_audit.py`):**
  - Trong `classify_close_outcome`, nếu `raw_reason == "stop_loss"` và có đủ `side`, `entry_price > 0`, `stop_loss > 0` mà `stop_loss` đã nằm ở phía bảo vệ hòa vốn/có lãi (`BUY: stop_loss >= entry_price`, `SELL: stop_loss <= entry_price`): phân loại là `"break_even"` khi `abs(stop_loss - entry_price) <= _infer_be_offset_cap(symbol, entry_price)` (kể cả khi `pnl_val < 0` nhẹ do trượt khớp, ví dụ `r > -0.25R`), và đồng bộ điều kiện kích hoạt SL cooldown giữa `experimental_flows.py` / `smc_auto.py` với `backtest_live_parity.py` (chỉ kích hoạt SL cooldown khi lệnh chưa dời SL về BE/Trail, tức `outcome == "SL"`).

#### [F-05] `MAJOR` — Giải mã `SHIELD_OVERFILTER_CHECK — XAUUSDc`, lỗi thiếu trường log `antitrap_shield` trong `ExperimentalFlowRunner` & nhánh `fvg_inducement_under_ob` chết
- **Vị trí:**
  - `data/tuning/monthly_audit_summary.json:180-189, 250` & `tools/agent_bus.py:2112`
  - `app/experimental_flows.py:2651, 2764-2775` vs `app/smc_auto.py:3721-3732`
  - `app/smc_strategy.py:1945-2003` & `app/configs/strategy_constants.py:26`
  - `scripts/monthly_strategy_audit.py:582-615`
- **Nguyên nhân nhân quả (3 tầng):**
  1. **Nguồn gốc cảnh báo `SHIELD_OVERFILTER_CHECK — XAUUSDc` trên Agent Bus:** File `data/tuning/monthly_audit_summary.json` hiện tại được sinh từ `2026-12-23T00:29:04Z` (trước khi `scripts/monthly_strategy_audit.py:173, 553` được vá lọc sự kiện giả lập). Trong `78` tín hiệu bị chặn (`-110.90R`, cứu `5` SL / lỡ `73` Win), có tới **`71` bản ghi là `TRAP_TEST: 71`** do unit test ghi rò rỉ vào `live_journal.jsonl`! Thực tế Khiên chống bẫy trên `XAUUSDc` chỉ chặn đúng **`7` lệnh** (`weak_doji_vs_impulse: 4`, `dead_rollover_session: 3`).
  2. **Lỗi thiếu trường dữ liệu trong `ExperimentalFlowRunner._evaluate_smc_poi_stack` (`app/experimental_flows.py:2764-2775`):** Khi `check_smart_antitrap_shield` chặn lệnh trên `X1, B1, G1` (đã ủy quyền 100% sang `ExperimentalFlowRunner`), hàm `self._journal("blocked", ...)` chỉ ghi `symbol, flow, mode, gate, reason, side, bar_time` — **bỏ quên hoàn toàn `"trap_code"`, `"entry"`, `"stop"`, `"sl_dist"`** (khác với `app/smc_auto.py:3721-3732`). Hậu quả là `scripts/monthly_strategy_audit.py:582-589` đọc `entry_v = 0.0 <= 0` nên gán `tcode = "unknown"` và **bỏ qua 100% mô phỏng phản thực tế (`saved_sl=0, missed_win=0, net_r=0`)** cho mọi sự kiện chặn mới của `X1, B1, G1`!
  3. **Nhánh `fvg_inducement_under_ob` là `100% Dead Code`, còn `enable_fvg_inducement_shield=True` đang hoạt động ngầm như bộ lọc xóa sạch FVG độc lập:**
     - Trong `app/smc_strategy.py:1952`, `fvg_inducement_under_ob` yêu cầu `(not has_mss or body_atr < 0.12 or not dir_ok)`. Nhưng do `L1_ALLOW_SFP_WITHOUT_MSS = False`, mọi tín hiệu đi tới `check_smart_antitrap_shield` đều đã vượt qua `has_mss_displacement` (`has_mss == True`, `dir_ok == True`, `body_atr >= displacement_mult >= 0.50 >> 0.12`), khiến điều kiện dòng `1952` **không bao giờ có thể bằng `True`**.
     - Ngược lại, tại `app/experimental_flows.py:2651` (và `scripts/backtest_live_parity.py:2063`), cờ `enable_fvg_inducement_shield=True` (đang bật trên `B1` và `G1`) lại lọc cứng: `not enable_fvg_inducement_shield or ep.zone.kind != "fvg" or ep.has_ob_fvg_overlap` — tức là **xóa sổ toàn bộ FVG độc lập ngay từ bước quét POI**, bất kể phía sau FVG đó có Order Block bẫy giá hay không! (Trên `G1` đã có `ob_only=True` nên trùng lặp; trên `B1` có `ob_only=False` nhưng thực tế bị ép chỉ đánh OB hoặc OB+FVG overlap — xem bằng chứng `B1` ngày `27/12 14:40Z` vào vùng `[fvg]` chính là FVG có overlap OB).
- **Hướng xử lý:**
  - **Vá ngay (`BUG_CODE_OR_PARITY`):** Bổ sung đủ `"trap_code"`, `"entry"`, `"stop"`, `"sl_dist"` vào payload `_journal("blocked", ...)` tại `app/experimental_flows.py:2765-2775`; chạy lại `scripts/monthly_strategy_audit.py` + `tools/agent_bus.py build` ở pha thực thi để làm sạch cảnh báo rác `TRAP_TEST: 71` khỏi `monthly_audit_summary.json`.
  - **Qua Backtest-first (`WEAK_STRATEGY_NEEDS_BACKTEST`):** Không tự ý gỡ dòng `2651` trên `B1` nếu chưa chạy A/B test chứng minh FVG độc lập trên `BTC B1` có kỳ vọng dương.

#### [F-06] `MAJOR` — Lệch đồng bộ `1:1` trong `tp_mode="tiered_clear_path_dol"` (`select_tiered_clear_path_dol_target`)
- **Vị trí:** `scripts/backtest_live_parity.py:745-765, 2589` vs `app/experimental_flows.py:4450-4515`; `app/liquidity_context.py:553-786`.
- **Kiểm tra 10 tham số mới & toán học `select_tiered_clear_path_dol_target`:**
  - **Đối xứng `BUY ↔ SELL`:** Đã kiểm tra toàn bộ các nhánh thu thập magnet (`find_liquidity_pools`, `setup_fvg_ce`, `range_eq_ema21`, `opposing_1h_ob`, `opposing_4h_ob`, `hard_wall_min_rr`, gom cụm `0.15 * ATR`, chọn Tier A Inward vs Tier B Outward, kẹp `[tp_floor_px, tp_ceiling_px]` và cổng cuối `effective_rr + 1e-9 < min_effective_rr`): **Đối xứng 100% `BUY ↔ SELL`**, không có lỗi chia `0` (`risk_f <= 0` và `cur_atr <= 0` đều được chặn fail-closed ở dòng `575-580`), không nhầm đơn vị pip/price (dùng `ATR` và `R` thuần giá), và `htf_1h_df` / `htf_4h_df` đều lọc nhân quả `cls <= pit_at` (không look-ahead).
  - **Phát hiện 2 điểm lệch Parity `Runtime ↔ Backtest`:**
    1. **Thiếu `_snap_dec(symbol, dol_res.target)` trong Backtest (`scripts/backtest_live_parity.py:765`):** `select_tiered_clear_path_dol_target` trả về `Decimal(str(round(final_tp_px, 6)))` (6 chữ số thập phân). Ở Runtime (`PaperTradingService.open_position_with_risk` dòng `854` và `LiveMT5TradingService` dòng `2102`), `take_profit` được làm tròn theo `tick_size` của mã (`0.01` với `BTCUSDc/USTECc`, `0.001` với `XAUUSDc/USOILc/USDJPYc`). Trong khi đó, nhánh `tiered_clear_path_dol` tại `scripts/backtest_live_parity.py:765` trả thẳng `float(dol_res.target)` **không qua `_snap_dec`** (khác với nhánh `legacy_rr` ở dòng `807` có gọi `target_d = _snap_dec(symbol, target_d)`). Nếu giá Bid chỉ chạm đúng mức TP đã làm tròn `0.01` của MT5 (ví dụ `50628.33`) nhưng chưa vượt phần lẻ `50628.334129`, Live chốt `TP` còn Backtest trượt `TP`!
    2. **Lệch độ dài cắt `setup_df` (`120` vs `300` nến) và ngưỡng `len(macro_dol_df) < 25`:** Tại `app/experimental_flows.py:4458, 4482`, `_causal_dol_tf` trả `None` nếu `macro_dol_df` có `< 25` nến và truyền `setup_df.tail(120)`, còn `scripts/backtest_live_parity.py:753-754, 2589` truyền `m_sub` (cho phép từ `12` nến) và `s_sub` dài `300` nến cho các luồng POI (làm giá trị `ema(setup_df["close"], 21)` tại `app/liquidity_context.py:678` chênh nhẹ ở chữ số thập phân cuối).
- **Hướng xử lý (vá ngay + unit test trong `tests/test_tiered_dol_tp.py`):**
  - Bọc `dol_tp_snapped = _snap_dec(symbol, dol_res.target)` tại `scripts/backtest_live_parity.py:765` (và làm tròn tương ứng trước khi ghi journal `"signal"` tại `app/experimental_flows.py:4514`).
  - Đồng bộ `setup_df.tail(120).reset_index(drop=True)` và điều kiện `len(macro_df) >= 25` bên trong `_compute_live_sl_tp` của `scripts/backtest_live_parity.py:745-760`.

#### [F-07] `MAJOR` — Lỗi biên trong `Dynamic Rolling ATR_15m Scaling` (`±10%` Deadband Step-Jump & Tắt nhầm `pct_floor`)
- **Vị trí:** `app/liquidity_context.py:216-218`, `app/configs/risk_profiles.py:276-285, 303-315, 349`, `scripts/build_daily_liquidity_map.py:820-835`, `scripts/backtest_live_parity.py:1267-1279`.
- **Nguyên nhân nhân quả (3 điểm):**
  1. **Tự vô hiệu hóa sàn bảo vệ `% giá` (`pct_floor`) khi giá biến động lớn (`app/liquidity_context.py:217` + `app/configs/risk_profiles.py:276-282, 303-315`):** Nếu `current_price / map_px > 1.80` hoặc `< 0.55` (hoặc file `daily_liquidity_map.json` thiếu `atr_15m_med`), `get_symbol_regime_volatility` trả `atr_15m_med = None`. Khi `regime_atr_15m is None`, `compute_regime_scale_factor` trả ngay `1.0` (bỏ qua luôn `0.75 * px_ratio` dù `current_price` hoàn toàn hợp lệ!), và `resolve_dynamic_sl_tp_bounds` đặt `pct_floor = 0.0` chỉ vì điều kiện thừa `regime_atr_15m is not None`! Tức là đúng vào lúc giá tăng vọt xa khỏi mốc tham chiếu cần sàn `min_sl_pct_floor` bảo vệ nhất thì cả `px_ratio` lẫn `pct_floor` đều bị tắt!
  2. **Bước nhảy gián đoạn `10%` tại rìa Deadband `±10%` kết hợp lệch tần suất cập nhật Map (1 giờ/lần) vs Backtest (15 phút/lần):** Tại `app/configs/risk_profiles.py:283-285`, khi `raw_ratio` nhích từ `1.1000` lên `1.1001`, hệ số `scale` **nhảy vọt từ `1.0000` lên `1.1001` (`+10.01%`)** (tương tự `0.9000 -> 0.8999` giảm sập `-10.01%`). Vì Runtime đọc `atr_15m_med` tĩnh từ `daily_liquidity_map.json` (chỉ cập nhật mỗi giờ lúc `XX:00:05 UTC`), còn Backtest (`_lookup_causal_regime_atr15`) tính lại median `2400` nến sau mỗi cây `15m`, khi `raw_ratio` dao động sát `0.90` hoặc `1.10`, chỉ chênh `0.0001` sẽ làm biên `SL/TP` giữa Live và Backtest lệch ngay `10%`.
  3. **Trường `"be_offset"` nhân `scale` bị bỏ không (`app/configs/risk_profiles.py:349`):** `resolve_dynamic_sl_tp_bounds` trả về `"be_offset": float(rprof.be_offset) * scale`, nhưng cả `live_trading.py:2684`, `paper_api.py:404`, `backtest_live_parity.py:846` và `smc_risk.py:468` đều lấy `rprof.be_offset` gốc không nhân `scale` (hiện đồng bộ 1:1 giữa Live và Backtest, nhưng khóa trả về trong dict bị thừa/gây hiểu nhầm).
- **Hướng xử lý:**
  - **Vá ngay (`BUG_CODE_OR_PARITY`):** Bỏ điều kiện thừa `regime_atr_15m is not None` khỏi phép tính `pct_floor = float(current_price) * float(rprof.min_sl_pct_floor)` tại `app/configs/risk_profiles.py:303-315` (vì `pct_floor` chỉ phụ thuộc `current_price` và `rprof.min_sl_pct_floor`, không ảnh hưởng tới kết quả khi `regime_atr_15m` bình thường).
  - **Qua Backtest-first nếu muốn làm mượt Deadband:** Việc chuyển Deadband từ hard-step sang soft-threshold liên tục sẽ làm đổi nhẹ biên SL/TP lịch sử ở các mã có `scale != 1.0` (`BTC, JPY, USOIL`), nên nếu thay đổi cần kiểm chứng Backtest-first.

#### [F-08] `MINOR` — Thiếu `origin_tag` khi mở lệnh Paper cô lập & thứ tự ưu tiên đọc `trigger_tf` trong `PaperTradingService`
- **Vị trí:** `app/experimental_flows.py:1750-1754, 4525`, `app/paper_api.py:503-526, 837`.
- **Nguyên nhân nhân quả:**
  1. Dòng `4525` gọi `self.service.open_position_with_risk(self.config.symbol, side, stop, target)` không truyền `origin=origin_tag`, khiến mọi vị thế trong 34 kho SQLite Paper cô lập đều ghi `origin = "auto_smc"` thay vì `"auto_<flow_id>"`.
  2. Trong `ExperimentalFlowRunner.__init__`, `self.service` không được gắn tham chiếu tới `runner` hay `experimental_flows`. Do đó, nếu một luồng thuộc nhóm `core_s1_tags / core_s2_tags` (`X1, B1, G1, J1, X5, E1`) chạy ở chế độ Paper mà không có dòng override `"trigger_tf"` riêng trong bảng `experimental_flow_configs` (lấy `trigger_tf` từ `configs/flows_seed.json`), hàm `_get_paper_momentum_frame` (`app/paper_api.py:508, 519`) sẽ ưu tiên đọc bảng di sản `paper_symbol_auto_state` trong `paper_trading.sqlite3` **trước** `eff_direct.config.trigger_tf` — có nguy cơ nạp nhầm khung thời gian cũ từ tháng 11 khi chấm `Momentum TP Extension` ở `85% TP`.
- **Hướng xử lý (vá ngay + unit test):**
  - Truyền `origin=origin_tag` vào `self.service.open_position_with_risk(..., origin=origin_tag)` tại `app/experimental_flows.py:4525`, đồng thời gán `self.service._owner_runner = self` để `_get_paper_momentum_frame` lấy trực tiếp `self._owner_runner.config.trigger_tf`.

#### [F-09] `MINOR` — Lệch mốc thời gian `quote_utc` vs `bar_close_utc` ở cổng `dead_rollover` & `opposing_htf_ob_room`
- **Vị trí:** `app/experimental_flows.py:4289-4290, 4382-4386` vs `scripts/backtest_live_parity.py:137-166, 1998` & `app/smc_auto.py:3689`.
- **Nguyên nhân nhân quả:**
  - `ExperimentalFlowRunner._execute_entry` dùng `quote_utc` (thời điểm tick đến, có thể trễ tới `45s` sau `bar_close_utc`) cho `is_in_dead_rollover` và `max(quote_utc, bar_close_utc)` cho `opposing_htf_ob_room`, trong khi Backtest và `SMCAutoEngine` dùng `bar_close_utc`.
- **Hướng xử lý (vá ngay + unit test):** Dùng thống nhất `bar_close_utc` (`trig_open + trig_dt`) cho cả hai cổng trong `app/experimental_flows.py`.

#### [F-10] `MINOR` — Chưa seed trạng thái Cooldown SL `12h` đầu kỳ cho `B6` và `B10` khi chạy Backtest đối chiếu Parity
- **Vị trí:** `scripts/backtest_live_parity.py:4103, 4340, 5650-5710` & `tools/parity_drift_audit.py:2002`.
- **Nguyên nhân nhân quả:**
  - Khi chạy `--days 7 --seed-carry-from-db`, các lệnh SL của `B10` (`same_side_sl_cooldown_hours=12.0`) hoặc `B6` (`failed_pool_cooldown_hours=12.0`) đóng trong khoảng `[start_utc - 12h, start_utc)` có hiệu lực chặn lệnh thực tế trong 12 giờ đầu cửa sổ kiểm toán nhưng chưa được nạp vào `last_sl_exit_by_side` / `recent_sl_pool_exits` của Backtest cũng như danh sách lý do miễn trừ trong `_detect_bt_only_gate_reasons` (vốn mới chỉ kiểm tra `BTC_SAME_SIDE_SL_COOLDOWN_HOURS = 4h`).
- **Hướng xử lý (vá ngay + unit test):** Bổ sung kiểm tra `same_side_sl_cooldown_hours` và `failed_pool_cooldown_hours` theo cấu hình từng luồng trong `tools/parity_drift_audit.py` và/hoặc seed từ SQLite khi bật `--seed-carry-from-db`.

---

### 3.2. Nhóm `WEAK_STRATEGY_NEEDS_BACKTEST` (Điểm yếu Ngữ nghĩa SMC & Hành vi Chiến lược — Bắt buộc qua `Backtest-first`)

#### [S-01] `MAJOR` — Kiểm toán Luồng mới `X11` (`silver_bullet`): Nhận nhầm nến trước giờ mở Killzone & Fallback Swing cũ đã vỡ
- **Vị trí:** `app/smc_strategy.py:648-675` (`check_silver_bullet_killzone`), `678-780` (`find_silver_bullet_zones`), `app/experimental_flows.py:2855-2936`, `scripts/backtest_live_parity.py:2353-2506`.
- **Kết quả kiểm toán chi tiết:**
  1. **Đồng bộ `Runtime ↔ Backtest` & Đối xứng `BUY ↔ SELL`:** Khớp `1:1` hoàn toàn giữa `experimental_flows.py` và `backtest_live_parity.py` (kể cả khóa `_silver_bullet_used_windows` tối đa 1 lệnh / cửa sổ `(day_id, win_tag)` và `_silver_bullet_seen_zones`). Toán học `BUY ↔ SELL` đối xứng 100%.
  2. **Múi giờ DST (`America/New_York`):** Dùng `ZoneInfo("America/New_York")` chuẩn xác qua cả mùa Đông (`EST = UTC-5`: `LDN 08:00–09:30 UTC`, `NY_AM 14:30–16:00 UTC`) lẫn mùa Hè (`EDT = UTC-4`: `LDN 07:00–08:30 UTC`, `NY_AM 13:30–15:00 UTC`), đều nằm gọn trong `london_ny_only=True` (`06:00–20:00 UTC`). *(Lưu ý nhỏ: nếu sau này bật `window_mode="ldn_nyam_nypm_60m"` vào mùa Đông EST, cây nến `14:55–15:00 NY` đóng lúc `20:00 UTC` sẽ bị `in_session_window` chặn do `hour_utc < 20`).*
  3. **Lỗi biên Off-By-One tại đầu cửa sổ Killzone (`app/smc_strategy.py:665-674`):**
     - `ny_min` được tính từ **`bar_close_utc`**, nhưng điều kiện lại viết bao gồm cả hai đầu: `180 <= ny_min <= 270` (`03:00–04:30 NY`) và `570 <= ny_min <= 660` (`09:30–11:00 NY`).
     - Với khung trigger `5min`, cây nến **`02:55–03:00 NY`** có `bar_close = 03:00 NY` (`ny_min == 180`) và cây nến **`09:25–09:30 NY`** có `bar_close = 09:30 NY` (`ny_min == 570`). Hai cây nến này diễn ra **100% TRƯỚC thời điểm mở cửa Killzone London (`03:00 NY`) và mở cửa chứng khoán Mỹ (`09:30 NY`)**, nhưng lại được tính là hợp lệ, biến cửa sổ `90 phút` (`18` nến `5m`) thành `95 phút` (`19` nến `5m`)!
     - Điều kiện nhân quả đúng cho các nến nằm trong Killzone khi tính theo `bar_close` phải là **`180 < ny_min <= 270`** và **`570 < ny_min <= 660`**.
  4. **Fallback `setup_frame` Swing Raid không kiểm tra tính nguyên vẹn (`app/smc_strategy.py:733-741` & tương tự ở `X10` dòng `617-627`):**
     - Khi không quét biên phiên Á / trước NY (`prior_session_hi/lo`), nhánh dự phòng lấy `lvl = float(rel_sw[-1].price)` từ `confirmed_swings(setup_frame.tail(48))` mà **không kiểm tra xem `lvl` đã bị các thân nến `1H`/`5m` phá vỡ từ nhiều giờ trước hay chưa**.
- **Đề xuất R&D (`Backtest-first`):** Dựng thí nghiệm A/B trong `scratch/` so sánh `180 < ny_min <= 270` + kiểm tra intact cho fallback swing trên `X11` (và `X10`).

#### [S-02] `MAJOR` — Kiểm toán Luồng mới `B12` (`ote_confluence`): Trễ 1 nến xác nhận Đa khung, Mở rộng Full-OTE khi không giao nhau & Trùng khóa `_ote_seen_zones`
- **Vị trí:** `app/smc_strategy.py:782-907` (`find_ote_confluence_zones`), `app/experimental_flows.py:2513-2523, 2545-2618`, `scripts/backtest_live_parity.py:2589-2690`.
- **Kết quả kiểm toán chi tiết:**
  1. **Đồng bộ `Runtime ↔ Backtest`, Chống Look-ahead & Đối xứng `BUY ↔ SELL`:**
     - Khớp `1:1` giữa `experimental_flows.py` và `backtest_live_parity.py`.
     - Trong Backtest (`dòng 2589`), `s_sub = s_df.iloc[max(0, idx_s - 300) : idx_s]` được cắt nhân quả tại từng mốc đóng nến `15m` (`idx_s`), và `conf_dt = max(c_ts, dts.iloc[bos_break_idx])` với `bos_break_idx = max(b_idx, peak_idx)` đảm bảo đỉnh/đáy con sóng `h1/l1` đã đóng xong trước khi tính Fib `[0.618, 0.79]` (**không bị look-ahead tương lai**).
     - Phép kẹp biên `[z_lo, z_hi]` cho `BUY` (`[pz.lower, min(ote_hi, pz.upper)]`) và `SELL` (`[max(ote_lo, pz.lower), pz.upper]`) hoàn toàn đối xứng (giữ trọn mép xa của POI về phía gốc sóng `0.79–1.00` và cắt mép gần ở biên `0.618`).
  2. **Điểm yếu 1 — Trễ 1 nến trigger khi `setup_tf != trigger_tf` (`app/experimental_flows.py:2515` & `scripts/backtest_live_parity.py:2607`):**
     - Áp dụng chung cho toàn bộ cụm `detect_poi_zones_by_kind` (`X4, X9, B3, B11, B12, O3, G4`): điều kiện `(z.effective_confirmed_at + setup_delta) <= latest_ts_utc` so sánh thời điểm đóng nến `setup` (`10:15`) với **`bar_open`** của nến `trigger` (`10:10`), thay vì `bar_close` (`10:15`). Hệ quả là ngay tại thời điểm `10:15` khi cả nến `15m` lẫn nến `5m` cùng đóng, vùng POI mới vẫn bị chặn, phải chờ tới `10:20` mới được kích hoạt.
  3. **Điểm yếu 2 — Bung rộng toàn hộp OTE khi POI không giao nhau (`app/smc_strategy.py:879-885`) & Trùng `formed_at` qua 2 con sóng (`dòng 845, 901`):**
     - Dòng `879` cho phép POI nằm ngoài `[ote_lo, ote_hi]` một khoảng đệm `0.05 * cur_atr`. Khi đó `ov_hi <= ov_lo`, dòng `883` gán `z_lo, z_hi = ote_lo, ote_hi` (bỏ hẳn tọa độ của POI `pz`, lấy nguyên hộp Fib!).
     - Vòng lặp `for orig_idx, bos_break_idx, l0, h1 in valid_legs:` duyệt tối đa `2` con sóng gần nhất; cùng một POI `pz` có thể khớp cả 2 con sóng và sinh ra 2 `SMCZone` có cùng `formed_at = pz.formed_at` nhưng khác `[z_lo, z_hi]` và `confirmed_at`, dùng chung khóa chống lặp `_ote_seen_zones` `(z.bias, z.formed_at)`.
- **Đề xuất R&D (`Backtest-first`):** Kiểm định A/B trên `B12` (và cụm `breaker_ob`/`unicorn`) cho việc đổi `<= latest_ts_utc` thành `<= bar_close_utc` và siết giao cắt thực sự `ov_hi > ov_lo`.

#### [S-03] `MAJOR` — Vi phạm Ngữ nghĩa SMC (`Wick != Body Close`) & Điểm mù *Double-Sweep* trên `BTC B5` (`swing_sweep_div`)
- **Vị trí:** `app/experimental_flows.py:3583, 3598-3603`, `scripts/backtest_live_parity.py:4018, 4032-4037`, `configs/flows_seed.json` (`B5: allow_double_sweep=false` vs `T1: allow_double_sweep=true`).
- **Nguyên nhân nhân quả:**
  - Khi `allow_double_sweep = False` (đang áp trên `BTC B5`), điều kiện `intact_ok` yêu cầu `mid_l.min() >= pl` (cho BUY) và `mid_h.max() <= ph` (cho SELL). Chỉ cần 1 râu nến thăm dò đầu tiên (`Wick Probe`) nhúng qua đáy/đỉnh cũ `1 tick` rồi đóng thân nến bên trong (chưa đủ phân kỳ RSI để vào lệnh), đáy/đỉnh `pl/ph` bị xóa sổ ngay lập tức, trong khi đáy/đỉnh của cây nến thăm dò chưa đủ `swing_left = 2` nến bên phải để trở thành swing mới — làm mất hoàn toàn nhịp quét thứ hai (*Double-Sweep / Inducement*), đúng trường hợp điển hình nêu tại `AGENTS.md` Mục 2.1.2 & 2.1.3.
  - Ngoài ra, chỉ số cắt `p_end = i - (sw + 1)` bỏ sót ứng viên `p1 = i - sw - 1` dù `sw` cây nến xác nhận bên phải của nó (`[i - sw .. i - 1]`) đều đã đóng trước cây nến `i`.
- **Đề xuất R&D (`Backtest-first`):** Chạy A/B + Walk-Forward trên `BTC B5` giữa `allow_double_sweep=False` (hiện tại) và `allow_double_sweep=True` (hủy swing chỉ bằng `Body Close` như `USTEC T1`), kết hợp sửa `p_end = i - sw`.

#### [S-04, S-05, S-06] `MINOR` — Các điểm yếu vi cấu trúc nhỏ cần ghi nhận cho lộ trình R&D
- **S-04 (`B10` `range_mean_reversion`, `app/experimental_flows.py:362-371`):** `confirmed_swings(trig_df.iloc[:-1], left=2, right=2)` hardcode `2` thay vì `cfg.swing_left` (`3`), và chỉ kiểm tra `hi_sw[-1]` / `lo_sw[-1]` mà không lọc bỏ các swing nội bộ đã bị thân nến đóng xuyên qua trước đó.
- **S-05 (`X9, B11` `find_unicorn_zones`, `app/smc_strategy.py:539-555`):** Ghép Breaker với bất kỳ FVG nào chồng lấp trong cửa sổ 300 nến mà không ràng buộc khoảng cách thời gian quanh cây nến phá vỡ Breaker (`bos_idx`), có thể làm mới `formed_at` của Breaker cũ bằng FVG mới hơn.
- **S-06 (`US_SESSION_HOURS_UTC` & `50% CE`, `app/experimental_flows.py:2257, 2270`, `scripts/backtest_live_parity.py:694, 709`):** `14 <= hr <= 21` kiểm tra giờ `open` của nến trigger thay vì giờ `close` (nến `15m` mở `13:45` đóng `14:00 UTC` chưa được cộng hệ số `1.25x` trần SL phiên Mỹ). Neo SL `50% CE` đồng bộ 1:1 giữa Live và Backtest.

---

## 4. Kiểm chứng Các Cơ chế Quản trị Rủi ro & Vòng đời Còn lại (`PASS 1:1`)

Các cơ chế dưới đây đã được đối chiếu từng dòng giữa `app/smc_risk.py`, `app/lifecycle_contract.py`, `app/live_trading.py`, `app/paper_api.py`, `app/paper_trading.py`, `scripts/backtest_live_parity.py` và `scripts/portfolio_replay.py`:

1. **Vòng đời Tick-Level (`Break-Even +1.2R`, `Partial Close 50% @ 85% TP`, `Momentum TP Extension +0.9R`, `Defensive Profit Lock 38% TP`, `Pre-News Shield +0.25R / 30m`):**
   - Hợp đồng `decide_near_tp_action` (`app/lifecycle_contract.py:93-212`) dùng chung 100% giữa `LiveMT5TradingService`, `PaperTradingService` và `_sim_forward_live_parity`.
   - Thứ tự ưu tiên khớp trên cùng một tick (`SL -> TP -> BE -> Pre-News Shield -> Near-TP 85%`), quy tắc giá thoát `BUY @ Bid / SELL @ Ask`, throttle `10,000 ms` cho `Near-TP`, và chặn kéo TP xuyên tường `MACRO_WALL_KINDS` (`0.25 * ATR` breathing room) khớp `1:1` hoàn toàn.
   - `Pre-News Shield` và `news_blackout` chỉ kích hoạt trên các luồng `live_mode=True` (tắt trên kho Paper cô lập), đồng bộ `1:1` giữa Runtime và Backtest (`live_cent_mode=bool(cfg.live_mode)`).
2. **`scripts/portfolio_replay.py` & `configs/flows_seed.json` (34 luồng SSOT):**
   - Toàn bộ 34 luồng trong `configs/flows_seed.json` khớp schema `ExperimentalFlowConfig`, `config_hash_match = true`, không có xung đột kho lưu trữ (`has_storage_collisions = false`), cô lập vốn/ngắt mạch ngày `-3.0R` theo từng luồng và `MAX_OPEN_PER_FLOW = 1` đồng bộ `1:1`.

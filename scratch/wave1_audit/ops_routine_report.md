# Báo Cáo Kiểm Toán Sâu Wave 1: Tầng Vận Hành Tự Động (Ops Routines), Tuning Pipeline, Graduation Gates, Agent Bus & Multi-Agent Harnesses

- **Phạm vi kiểm toán:** 100% Read-Only trên `scripts/tuning_*.py`, `scripts/update_smc_params.py`, `scripts/daily_flow_promotion_audit.py`, `app/sl_drift.py`, `app/tuning_journal.py`, `app/routine_state.py`, `scripts/monthly_strategy_audit.py`, `scripts/build_daily_liquidity_map.py`, `scripts/purge_old_data.py`, `tools/agent_bus.py`, `tools/parity_drift_audit.py`, `tools/quant_tournament_harness.py`, `tools/boss_review_harness.py`, `tools/radartrading_mcp.py`, `tools/radartrading_ops/*`, `scripts/research_journal.py`, `tools/agent_hooks.py`, `scripts/shift_left_check.py`, `.agents/skills/quant-entry-optimizer/scripts/*.py`, đối chiếu trực tiếp với `configs/flows_seed.json` (34 luồng), `app/experimental_flows.py`, `app/smc_auto.py`, `app/smc_strategy.py`, `app/liquidity_context.py`, `app/config_ledger.py`, `app/effective_config.py` và `scripts/backtest_live_parity.py`.
- **Trạng thái workspace:** 100% Read-Only (không chỉnh sửa bất kỳ file code hay DB nào).

---

## Tổng Hợp Danh Mục Phát Hiện (Theo Mức Độ Nghiêm Trọng)

| Mã lỗi | Mức độ | Nhóm | File & Dòng chính | Tóm tắt phát hiện |
| :--- | :---: | :--- | :--- | :--- |
| **OPS-01** | **BLOCKER** | Tuning Parity (34 Flows) | `scripts/tuning_build_dataset.py:45-78, 1054-2245` | `tuning_build_dataset.py` hoàn toàn **bỏ sót `analyze_market_context` + `evaluate_flow_context_gate`** (đang bắt buộc cho cả 34 luồng ở Live `app/experimental_flows.py:2272, 4151` và `scripts/backtest_live_parity.py:160`), làm tập tín hiệu và điểm chấm tuning lệch nặng so với runtime. |
| **OPS-02** | **BLOCKER** | Tuning Parity (`X1, B1, G1` & Dual-Scan) | `scripts/tuning_build_dataset.py:2134-2222, 2395-2437`; `scripts/tuning_report.py:322-343, 1656-1665` | (1) `replay_specialized_flow` cho `smc_poi_stack` (`X1, B1, G1`) bỏ sót `check_smart_antitrap_shield`, sai dung sai phá vùng (`0.0` thay vì `0.35*ATR`), ép `trigger_invalidation` cứng cho cả `X1`, thiếu giới hạn 3-zone stack (`L1_POI_STACK_SIZE=3`). (2) Chạy song song quét legacy `L1+L2` cấp symbol (`analyze_symbol`) vốn đã ủy quyền 100% sang `ExperimentalFlowRunner` (`app/smc_auto.py:644-725`), không có `tiered_clear_path_dol`, và tách rời khóa cooldown 3 ngày `(SYM, param)` vs `(SYM:FLOW, param)` gây ghi đè chéo lên `X1, X5, B1, E1, G1`. |
| **OPS-03** | **BLOCKER** | Param Mutation Safety | `scripts/update_smc_params.py:276-460, 560-705` | `update_smc_params.py` **không kiểm tra `check_open_positions_for_flow` (Open-Position Lock)** và ghi đè trực tiếp SQLite + `configs/flows_seed.json` trên đĩa **trước khi** gọi HTTP API, cho phép đổi khung thời gian / tham số ngay khi luồng đang có lệnh `OPEN` hoặc làm lệch trạng thái đĩa so với RAM khi API trả `409/400`. |
| **OPS-04** | **MAJOR** | Forensics `SHIELD_OVERFILTER_CHECK (-110.90R)` | `tools/agent_bus.py:1975`; `data/tuning/monthly_audit_summary.json:2425-2434`; `app/tuning_journal.py:67-86`; `app/experimental_flows.py:2784-2796` | Giải mã chính xác dòng `-110.90R (78 chặn, cứu 5 SL < bỏ lỡ 73 Win)`: **71/78 tín hiệu là dữ liệu test rác `TRAP_TEST`** còn lưu trong `monthly_audit_summary.json` (tạo ngày `2026-12-23`, trước khi dọn `live_journal.jsonl`), được `agent_bus.py:1975` nạp mù quáng mỗi ngày mà không kiểm tra cờ `TRAP_TEST`/tuổi file. Đồng thời `app/experimental_flows.py:2784` ghi `antitrap_shield` thiếu `trap_code, entry, stop, sl_dist`, làm mất hoàn toàn khả năng chấm phản thực tế cho `X1, B1, G1`, còn `tuning_journal.py:85` chưa chặn chuỗi `trap_code="TRAP_TEST"`. |
| **OPS-05** | **MAJOR** | Tuning Parity (`Tiered Clear-Path DOL` 10 params) | `scripts/tuning_build_dataset.py:1239, 1272-1289, 1341-1365` | (1) Trong vòng quét lưới `RR_LEVELS` (`1.2..2.5`), khi `dol_rr_res.target is None` (bị cổng DOL/tường chặn từ chối vào lệnh ở mức RR mới), dòng `1359` không loại lệnh mà **fallback ngược về `adj_tp_d` của `flow_rr` cũ** và vẫn chấm lệnh thắng/thua; ngược lại lệnh bị từ chối ở `flow_rr` hiện tại bị `return` sớm ở dòng `1289` khiến các mức `RR` thấp hơn trong lưới bị mất mẫu. (2) Truyền `entry=fill_entry` (đã cộng `slippage_cost`) nhưng `risk=sl_dist` tính từ `quote_entry` (chưa cộng `slippage_cost`). |
| **OPS-06** | **MAJOR** | Tuning Parity (`X11 silver_bullet`, `B12 ote_confluence`, `X7`, `B5/T1`) | `scripts/tuning_build_dataset.py:1533-1565, 1690-1712, 2084-2126, 2208-2217, 2317-2365`; `scripts/tuning_report.py:1012-1015` | (1) `X11` (`silver_bullet`) và `B12` (`ote_confluence`) đánh dấu khóa một-lần `used_sb_windows` / `seen_ote_zones` ngay tại ngưỡng nới lỏng `disp_mult=0.30` (thậm chí trước cả khi tính SL/TP ở dòng `2216`), nuốt mất các kèo `disp_mult >= 0.45` phía sau trong cùng killzone/zone, đồng thời tính ATR bằng `np.mean(tr_arr)` (SMA-14) thay vì Wilder RMA `atr(win45, 14)`. (2) `X7` (`ema_pullback`) bỏ sót hoàn toàn cổng `late_session_start_utc=15` + `late_session_max_setup_e21_stretch_atr=1.5`. (3) `B5/T1` (`swing_sweep_div`) `drop_duplicates("entry_time")` trước khi lọc `div_valid == True` ở `tuning_report.py:1013` làm rớt lệnh hợp lệ. (4) `signature` cache incremental ở `tuning_build_dataset.py:2317-2365` thiếu >15 tham số chiến lược nên đổi cấu hình không tự rebuild parquet. |
| **OPS-07** | **MAJOR** | Tuning Lifecycle Parity | `scripts/tuning_common.py:187-292` | `simulate_trade` chỉ mô phỏng dời `BE +1.2R` và đóng 100% tại TP/SL/Timeout; **thiếu hoàn toàn vòng đời hiện hành** (`Partial TP 50% + TP Extension`, `Defensive Lock`, `Trailing SL` trong `app/lifecycle_contract.py` & `scripts/backtest_live_parity.py`), làm méo kỳ vọng `Net R` và điểm tối ưu `primary_rr`. |
| **OPS-08** | **MAJOR** | Agent Bus `gate_stats_14d` Counterfactual | `tools/agent_bus.py:884-1010` | `_load_gate_counterfactuals` chỉ đọc `data/ohlcv/15min` (bỏ qua khung trigger gốc 3m/5m), dùng `np.searchsorted(t_ms_arr, bar_ms, side="right")` làm nhảy cóc bỏ qua 5–14 phút hành động giá ngay sau điểm vào lệnh, áp cứng `TP = 1.5R` không BE/spread/slippage cho mọi luồng, không khử trùng lặp `(flow, gate, side, bar_time)` khi `quote_freshness` retry nhiều lần trên cùng nến, và không gọi bộ lọc sự kiện giả lập (`TRAP_TEST` / lag bất thường). |
| **OPS-09** | **MAJOR** | Quant Skill Tooling (34-Flow Roster) | `.agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py:33, 205, 252, 264` | Hardcode danh sách cũ chỉ **24 luồng** (bỏ sót 10 luồng đang chạy: `X9, X10, X11, B8, B9, B10, B11, B12, O3, G4`), điều kiện `if len(wanted) < 24:` vô hiệu hóa bộ lọc khi truyền 24–33 luồng, và `all_tfs` thiếu `45min` (`X6, X10`), `2h` (`X2, G2`), `1d` (`B10, E1, J1`). |
| **OPS-10** | **MINOR** | Agent Bus Dataset Analytics | `tools/agent_bus.py:761-829` | `_load_dataset_analytics` tính `by_session` và `co_entry_overlap` từ `FLOW_<FID>_signals.parquet` nhưng chỉ lọc `swing_left` và `mss_ratio`, bỏ sót `pen_atr`, `wick_ratio`, `tol`, `pool_score`, `div_valid` và bước khử chồng lệnh `greedy()`, làm phóng đại số lệnh và tỷ lệ trùng lệnh của nhóm luồng SFP/Divergence. |
| **OPS-11** | **MINOR** | BOSS Ops Audit Parsing | `tools/radartrading_ops/boss_ops.py:508-512` | `audit_boss_operations` không ưu tiên `origin_flow_id`, không bóc tiền tố `WATCH(...)` / `MANUAL(...)` khỏi `flow_id`, và cắt `signal_id.split(":", 1)[1]` làm `pos_id` mà không loại trừ tiền tố `WATCH:` / `MANUAL:` / `REPLAY:` / `PIT:` (không đồng bộ với `tools/agent_bus.py:1215-1226`). |
| **OPS-12** | **MINOR** | Data Purge & Report Cleanup | `scripts/purge_old_data.py:206-215, 355-420` | Dùng đường dẫn tương đối theo CWD (`"reports"`, `"scratch/vector_mmap"`, `settings.*_dir`) thay vì neo vào `ROOT_DIR`; `purge_old_reports` chỉ xóa `daily_report_*` và `trade_history_*`, bỏ sót `reports/tuning_report_YYYY-MM-DD.md` cũ (dù `tuning_run.py:86` gọi hàm này để dọn báo cáo tuning). |
| **OPS-13** | **MINOR** | A/B Manifest Gate Parity | `.agents/skills/quant-entry-optimizer/scripts/ab_compare_manifests.py:227-240` | Cổng `SL_DRIFT` chỉ kiểm tra `daily_sl_slope_pct_per_day` (không có nhánh miễn trừ `tail_sl_pct <= b_drift["tail_sl_pct"] - 10.0` và cổng `start_utc_match` như `tools/radartrading_ops/safe_patch.py:287-295`), chỉ in `WARN` và luôn thoát `exit 0`. |
| **OPS-14** | **MINOR** | Quy tắc Zero-Comment (`AGENTS.md` Mục 1) | `scripts/tuning_report.py`, `scripts/tuning_run.py`, `app/routine_state.py`, `app/tuning_journal.py` | Tồn tại `#` comment và `"""..."""` docstring cũ trong các file vận hành/tuning (chỉ lọt qua `--staged` do không nằm trong diff mới, nhưng trượt khi chạy `scripts/shift_left_check.py --no-comments`). |

---

## Phần 1. Kiểm Toán Tuning Pipeline, Daily Ops (`04:00`) & Giải Mã `SHIELD_OVERFILTER_CHECK (-110.90R)`

### 1.1. Giải mã pháp y dòng cảnh báo `SHIELD_OVERFILTER_CHECK — XAUUSDc (-110.90R, cứu 5 SL < bỏ lỡ 73 Win)` (**OPS-04 — MAJOR**)

Kết quả truy vết trực tiếp từ `data/agent_bus/digest_latest.json`, `data/tuning/monthly_audit_summary.json` và `data/tuning/live_journal.jsonl`:

1. **Nguồn phát sinh con số `78 chặn / 5 SL / 73 Win / -110.90R`:**
   - Trong `data/agent_bus/digest_latest.json:198`, dòng cảnh báo nằm ở trường `monthly_flags` (được `tools/agent_bus.py:1975` copy nguyên văn 3 cờ đầu tiên từ `data/tuning/monthly_audit_summary.json`).
   - Trong `data/tuning/monthly_audit_summary.json:2425-2434` (sinh lúc `2026-12-23T00:29:04Z`), mục `antitrap_shield_by_symbol["XAUUSDc"]` ghi rõ:
     - `"blocked": 78, "saved_sl": 5, "missed_win": 73, "net_r": -110.9`
     - `"by_trap": {"weak_doji_vs_impulse": 4, "dead_rollover_session": 3, "TRAP_TEST": 71}`
   - **Bản chất:** **71 trên 78 bản ghi là sự kiện giả lập `TRAP_TEST`** từ unit test bị lọt vào `data/tuning/live_journal.jsonl` trước ngày `2026-12-23` với mức giá giả định (`entry`/`sl_dist` cố định). Khi `monthly_strategy_audit.py` (phiên bản trước khi có bộ lọc `TRAP_TEST`) nạp nến `XAUUSDc` thật để chạy `simulate_trade`, mức giá giả lập lệch xa giá thị trường thật khiến cả 71 bản ghi chạm TP ngay trên cây nến đầu tiên (`71 * ~1.6R ≈ -113.6R`), tạo ra con số ảo `73 Win / -110.90R`!
   - Kiểm tra thực tế `data/tuning/live_journal.jsonl` hiện tại (799 dòng): toàn bộ 71 dòng `TRAP_TEST` đã được dọn sạch, chỉ còn đúng **20 sự kiện `antitrap_shield` thật trên toàn hệ thống** (`weak_doji_vs_impulse: 10`, `dead_rollover_session: 10`; không có bản ghi trùng `(symbol, flow, side, bar_time)`).
2. **Tại sao lỗi đã sửa trong `monthly_strategy_audit.py` nhưng vẫn hiện trên Agent Bus mỗi ngày?**
   - `scripts/monthly_strategy_audit.py:199-203, 552, 600` đã bổ sung lọc `TRAP_TEST` và lọc giá lệch >25% so với nến thật, nhưng script này **chỉ chạy vào `09:00` ngày `01` hàng tháng**. File `data/tuning/monthly_audit_summary.json` trên đĩa vẫn là bản cũ từ `2026-12-23` (thậm chí phần `roster` ở dòng `63, 83, 143` vẫn ghi danh sách cũ `11 Luồng B1-B11`, `10 Luồng X1-X10`, `T1 Breaker OB`).
   - `tools/agent_bus.py:1975` đọc thẳng `(monthly or {}).get("flags")` đưa vào `digest_latest.json` mỗi ca `04:00` hàng ngày mà **không lọc cờ sinh từ dữ liệu bẩn `TRAP_TEST`** và không kiểm tra độ trễ/phiên bản schema của `monthly_audit_summary.json`.
3. **Hai lỗ hổng ngầm đi kèm trong ghi nhật ký `antitrap_shield`:**
   - **`app/tuning_journal.py:67-86`:** `_payload_has_mock(payload)` chỉ chặn đối tượng `unittest.mock.Base` hoặc chuỗi chứa `"MagicMock"` / `"AsyncMock"`, **không chặn** `payload.get("trap_code") == "TRAP_TEST"` khi test truyền dict thuần vào đường dẫn mặc định.
   - **`app/experimental_flows.py:2784-2796` (`_evaluate_smc_poi_stack`):** Khi `check_smart_antitrap_shield` chặn lệnh của các luồng `smc_poi_stack` (`X1, B1, G1`), lệnh gọi `self._journal("blocked", ...)` chỉ ghi `symbol, flow, mode, gate="antitrap_shield", reason, side, bar_time` — **bỏ sót hoàn toàn `trap_code`, `entry`, `stop`, `sl_dist`, `zone_low`, `zone_high`**! Hệ quả là cả `scripts/monthly_strategy_audit.py:590-594` lẫn `tools/agent_bus.py:948-968` đều không thể chạy `simulate_trade` phản thực tế cho mọi sự kiện chặn khiên mới từ `ExperimentalFlowRunner` (`X1, B1, G1`).
- **Hướng sửa:**
  1. Trong `app/experimental_flows.py:2784-2796`, tính hoặc truyền đủ `trap_code=shield.trap_code`, `entry`, `stop`, `sl_dist`, `zone_low`, `zone_high` vào `self._journal("blocked", ...)`.
  2. Trong `app/tuning_journal.py:85`, chặn ghi vào `DEFAULT_JOURNAL_PATH` khi `str(payload.get("trap_code") or "").strip().upper() == "TRAP_TEST"` (trừ khi truyền `path` riêng cho test).
  3. Trong `tools/agent_bus.py:1975`, bỏ qua hoặc đánh dấu stale các `monthly_flags` nếu `monthly_audit_summary.json` chứa `"TRAP_TEST"` trong `antitrap_shield_by_symbol` hoặc `generated_at` cũ hơn lần cập nhật roster, đồng thời chạy lại `monthly_strategy_audit.py` để làm sạch cache `monthly_audit_summary.json`.

---

### 1.2. Sai lệch Parity 1:1 giữa `tuning_build_dataset.py` (`BUILDER_VERSION=32`) / `tuning_report.py` và 34 luồng hiện hành

Đối chiếu từng nhánh chiến lược của cả 34 luồng (`X1..X11`, `B1..B12`, `T1`, `O1..O3`, `E1..E3`, `G1, G2, G4`, `J1`) giữa `app/experimental_flows.py` + `scripts/backtest_live_parity.py` và `scripts/tuning_build_dataset.py`:

#### (A) Bỏ sót hoàn toàn cổng `MarketContext` (`evaluate_flow_context_gate`) trên cả 34 luồng (**OPS-01 — BLOCKER**)
- **Vị trí:** `scripts/tuning_build_dataset.py:45-78, 600-950, 1054-2245` đối chiếu `app/experimental_flows.py:2272-2282, 4148-4169` và `scripts/backtest_live_parity.py:121, 160`.
- **Nguyên nhân gốc:** Mọi luồng ở runtime và `backtest_live_parity.py` đều đánh giá `analyze_market_context(setup_df, macro_df, trigger_df, ...)` và chặn lệnh qua `evaluate_flow_context_gate(ctx, poi_kind=..., side=..., trigger_tf=...)` (`origin_ok`, `phase_ok`, `accum_ok`). `tuning_build_dataset.py` không hề import hay gọi hai hàm này trong cả `replay()` lẫn `replay_specialized_flow()`.
- **Ảnh hưởng:** Các tín hiệu bị chặn bởi `market_context` ở Live/Backtest vẫn được phát sinh vào `data/tuning/dataset/FLOW_*_signals.parquet` và được `tuning_report.py` dùng để tối ưu hóa tham số (`displacement_mult`, `primary_rr`, `swing_left`, ...), dẫn đến chọn tham số tối ưu trên phân phối lệnh khác với thực tế.
- **Hướng sửa:** Tích hợp tính `analyze_market_context` theo nến đã đóng (`setup_sub`, `macro_sub`, `trig_sub`) và chặn bằng `evaluate_flow_context_gate` trước khi gọi `emit_row` trong `replay_specialized_flow` (tăng `BUILDER_VERSION` lên `33`).

#### (B) Sai lệch nặng ở nhóm `smc_poi_stack` (`X1, B1, G1`) & Xung đột Dual-Scan Legacy `L1+L2` (**OPS-02 — BLOCKER**)
- **Vị trí:** `scripts/tuning_build_dataset.py:2134-2222, 2260-2310, 2395-2437`; `scripts/tuning_report.py:322-343, 1656-1665`; `app/smc_auto.py:644-725`.
- **Nguyên nhân gốc:**
  1. Trong `replay_specialized_flow` khi `poi_kind == "smc_poi_stack"` (`X1, B1, G1`):
     - **Thiếu `check_smart_antitrap_shield`:** Không gọi khiên chống bẫy (`B1` bật `enable_fvg_inducement_shield=True, weekend_require_mss=True`; `G1` bật `enable_fvg_inducement_shield=True`; `X1` cũng qua `check_smart_antitrap_shield` ở `app/experimental_flows.py:2769`).
     - **Sai điều kiện hủy vùng POI:** Dòng `2179-2193` hủy vùng ngay khi `sc_sub < cz.lower` hoặc `tc_sub < cz.lower` (dung sai `0.0`, kiểm tra cả setup lẫn trigger cho mọi luồng), trong khi `app/experimental_flows.py:2696-2719` dùng dung sai thở `tol_inv = L1_RETEST_BREATHING_ATR * cur_atr` (`0.35 * ATR`) và chỉ kiểm tra nến trigger khi `cfg.trigger_invalidation == True` (`X1` cấu hình `trigger_invalidation=False`).
     - **Sai thứ tự & giới hạn ngăn xếp POI:** Runtime lấy tối đa `L1_POI_STACK_SIZE = 3` vùng mới nhất + vùng cực trị và chọn vùng đầu tiên chạm retest (`alive_zones[0]`), không áp `zone_ttl_bars`; còn `tuning_build_dataset.py:2165-2196` lại cắt theo `zone_ttl_bars` và lấy `alive_z[-1]`.
  2. **Chạy trùng hai hệ thống chấm điểm trên cùng luồng lõi:** Tại runtime (`app/smc_auto.py:644-725`), `_flow_delegated_to_unified(1)` và `_flow_delegated_to_unified(2)` trả `True` cho toàn bộ 5 luồng lõi còn hoạt động (`X1, X5, B1, E1, G1`), còn các slot khác đều bị tắt qua `disabled_core_slots` (ví dụ `USDJPYc` chỉ chạy `J1` `asian_sweep`, không hề chạy L1/L2). Thế nhưng `tuning_build_dataset.py` và `tuning_report.py` vẫn chạy cả `build_symbol`/`analyze_symbol` (quét L1+L2 hợp nhất theo symbol cho cả 5 mã, không có `tiered_clear_path_dol`) **lẫn** `build_specialized_flow`/`analyze_specialized_flow` cho 34 luồng. Khóa cooldown 3 ngày ở `tuning_report.py:322-343` tách riêng `(SYM, param)` và `(SYM:FLOW, param)` nên hai nhánh có thể đề xuất tham số ngược nhau cho `X1/X5/B1/E1/G1` hoặc phá khóa cooldown 3 ngày của nhau.
- **Hướng sửa:** Đồng bộ nhánh `smc_poi_stack` trong `replay_specialized_flow` khớp 1:1 với `_evaluate_smc_poi_stack` (gồm `tol_inv = 0.35 * cur_atr`, `cfg.trigger_invalidation`, 3-zone stack + extreme zone, và `check_smart_antitrap_shield`); vô hiệu hóa hoặc chuyển nhánh legacy `analyze_symbol` sang chế độ chỉ tham chiếu cho các slot không ủy quyền để `resolve_effective_flow_configs()` (34 luồng) trở thành nguồn chấm điểm duy nhất, và hợp nhất khóa cooldown giữa symbol core slot và flow ID tương ứng (`core_slot_flow_id`).

#### (C) Lỗi lưới `RR_LEVELS` & lệch `entry`/`risk` khi chấm 10 tham số `tp_mode="tiered_clear_path_dol"` (**OPS-05 — MAJOR**)
- **Vị trí:** `scripts/tuning_build_dataset.py:1121-1135, 1210-1215, 1239-1365`.
- **Nguyên nhân gốc:**
  - `tuning_build_dataset.py` đã nạp đủ 10 trường (`tp_mode` + 9 trường `TieredDOLParams`) vào `dol_params_cfg` và `signature`, nhưng xử lý lưới `RR_LEVELS` (`1.2, 1.5, 1.8, 2.0, 2.2, 2.5`) bị lỗi logic hai chiều:
    1. Ở dòng `1288-1289`, nếu tại `primary_rr = flow_rr` hiện hành `dol_flow_res.target is None or dol_flow_res.rejected_gate is not None`, hàm `emit_row` gọi `return` bỏ luôn cả dòng dữ liệu — khiến `tuning_report.py` mất toàn bộ các lệnh lẽ ra **được phép vào** khi hạ `primary_rr` xuống mức thấp hơn (ví dụ từ `2.0` xuống `1.5`).
    2. Ngược lại, ở dòng `1342-1365`, với một lệnh qua được cổng ở `flow_rr = 1.5`, khi tính cột `out_22 / r_22` (`rr = 2.2`), nếu `dol_rr_res.target is None` (ở `primary_rr = 2.2` lệnh bị tường HTF / trần RR chặn, thực tế **không vào lệnh**), dòng `1359` lại viết:
       `rr_tp_d = abs(float(dol_rr_res.target) - fill_entry) if dol_rr_res.target is not None else adj_tp_d`
       Tức là thay vì ghi nhận lệnh bị chặn ở `rr = 2.2`, nó **dùng lại TP của `flow_rr = 1.5`** để chấm cho cột `rr = 2.2`!
  - Ngoài ra, dòng `1210` tính `sl_dist` từ `quote_entry` (chưa có `slippage_cost`), nhưng dòng `1272` lại truyền `entry=fill_entry` (đã cộng `slippage_cost`) cùng `risk=sl_dist` vào `select_tiered_clear_path_dol_target` (khác với `scripts/backtest_live_parity.py:721-745` dùng `entry_d` và `risk_d` đồng nhất trước slippage khớp lệnh).
- **Hướng sửa:** Truyền `entry=quote_entry, risk=sl_dist` vào `select_tiered_clear_path_dol_target` khớp 1:1 với `backtest_live_parity.py`; trong vòng lặp `for rr in RR_LEVELS`, tính `dol_rr_res` độc lập cho từng `rr` (chỉ bỏ dòng khi **mọi** `rr` trong `RR_LEVELS + [flow_rr]` đều bị `rejected_gate`), và đánh dấu `out_<tag> = "SKIP"` (để `specialized_flow_events` loại khỏi tập lệnh ở mức `rr` đó) khi `dol_rr_res.target is None or dol_rr_res.rejected_gate is not None`.

#### (D) Lỗi Parity trên `X11` (`silver_bullet`), `B12` (`ote_confluence`), `X7` (`ema_pullback`), `B5/T1` (`swing_sweep_div`) & Cache `signature` (**OPS-06 — MAJOR**)
1. **`X11` (`silver_bullet`) — `scripts/tuning_build_dataset.py:2084-2126`:**
   - Khóa `used_sb_windows.add((day_sb, kz_sb))` bị ghi ngay khi có tín hiệu vượt ngưỡng sàn `disp_mult=0.30` (dòng `2115`), trước cả khi kiểm tra cổng DOL/wall room trong `emit_row`! Nếu đầu phiên killzone có một cây nến yếu `0.31x ATR` (hoặc một kèo bị cổng DOL từ chối trong `emit_row`), cửa sổ killzone đó bị khóa chết, làm mất kèo Silver Bullet chuẩn `>= 0.45x ATR` xuất hiện 10–30 phút sau khi `tuning_report.py` quét `displacement_mult >= 0.45`.
   - Dòng `2111` tính `w45_atr_sb = float(np.mean(tr_arr[max(1, i - 13) : i + 1]))` (trung bình cộng đơn giản SMA-14), trong khi `find_silver_bullet_zones` và `has_mss_displacement` (`app/smc_strategy.py:669, 1194`) đều dùng **Wilder RMA** `atr(..., period=14)`.
2. **`B12` (`ote_confluence`) & nhóm POI — `scripts/tuning_build_dataset.py:2208-2222`:**
   - Tương tự `X11`, dòng `2216` gọi `seen_ote_zones.add((z.side, pd.Timestamp(z.formed_at)))` ngay ở ngưỡng sàn `displacement_atr=0.30` và trước `emit_row` (khác với `scripts/backtest_live_parity.py:2752` chỉ khóa sau khi đã tính xong SL/TP hợp lệ tại đúng `cfg.displacement_mult`), đồng thời dòng `2210` cũng dùng SMA-14 `np.mean(tr_arr)` thay vì Wilder RMA `atr(win45, 14)`.
3. **`X7` (`ema_pullback`) — `scripts/tuning_build_dataset.py:1690-1712`:**
   - `configs/flows_seed.json:476-477` cấu hình cho `X7`: `"late_session_start_utc": 15, "late_session_max_setup_e21_stretch_atr": 1.5` (thực thi bởi `check_late_session_setup_e21_exhaustion` tại `app/experimental_flows.py:3227-3241`). `tuning_build_dataset.py` hoàn toàn không có cổng này.
4. **`B5, T1` (`swing_sweep_div`) — `scripts/tuning_build_dataset.py:1533-1565` & `scripts/tuning_report.py:1012-1015`:**
   - Tại `tuning_report.py:1013`, `s = s.sort_values(["entry_time", "pivot_rank"]).drop_duplicates("entry_time")` chạy **trước** dòng `1015` `s = s[s["div_valid"].eq(True)]`. Nếu `pivot_rank=0` đạt `pen_atr` và `wick_ratio` nhưng `div_valid=False`, còn `pivot_rank=1` trên cùng cây nến có `div_valid=True`, `drop_duplicates("entry_time")` xóa mất `pivot_rank=1` rồi dòng sau xóa nốt `pivot_rank=0`, làm mất lệnh hợp lệ.
   - Tại `tuning_build_dataset.py:1564`, trên nến outside bar quét cả hai đầu, lệnh `break` dừng ngay ở chiều `"buy"` thay vì xét cả `"buy"` và `"sell"` theo độ lệch RSI lớn nhất như `app/experimental_flows.py:3625-3695`.
5. **Thiếu tham số trong `signature` incremental cache — `scripts/tuning_build_dataset.py:2317-2365`:**
   - `signature` trong `build_specialized_flow` bỏ sót hàng loạt tham số quyết định tín hiệu: `late_session_start_utc`, `late_session_max_setup_e21_stretch_atr`, `ob_only`, `composite_poi`, `enable_fvg_inducement_shield`, `weekend_require_mss`, `trigger_invalidation`, `zone_ttl_bars`, `asia_weekend_only`, `bb_period`, `bb_std`, `min_setup_e21_stretch_atr`, `d1_trend_align_adx`, `require_sweep_confirm`, `sweep_lookback_bars`, `same_side_sl_cooldown_hours`, `failed_pool_cooldown_hours`, `counter_htf_min_macro_stretch_atr`, `macro_swing_left`, `allow_counter_setup`. Khi đổi bất kỳ tham số nào trong số này, chạy `tuning_build_dataset.py` chế độ incremental (mặc định hàng ngày lúc `04:00`) sẽ thấy `meta.get("signature") == signature` và **giữ nguyên dữ liệu parquet cũ** trừ 2 ngày cuối (`RECOMPUTE_TAIL`).
- **Hướng sửa:**
  - Dùng `compute_flow_config_hash(dataclasses.asdict(cfg))` (từ `app/effective_config.py`) kết hợp `BUILDER_VERSION` và `flow_sls` làm `signature` để đảm bảo đổi bất kỳ tham số chiến lược nào cũng tự động rebuild full dataset của luồng đó.
  - Bổ sung `check_late_session_setup_e21_exhaustion` cho `ema_pullback`; sửa `atr(win45, 14)` chuẩn Wilder RMA; chỉ khóa `used_sb_windows` / `seen_ote_zones` ở bước lọc sự kiện theo `displacement_mult` mục tiêu (tương tự `greedy()` trong `tuning_report.py`) hoặc sau khi qua ngưỡng `cfg.displacement_mult` thực tế và `emit_row` trả về thành công; trong `tuning_report.py:1012-1015`, lọc `div_valid` (khi `cfg.require_rsi_divergence` bật) **trước** `drop_duplicates("entry_time")`.

#### (E) Thiếu vòng đời lệnh hiện đại trong `simulate_trade` (**OPS-07 — MAJOR**)
- **Vị trí:** `scripts/tuning_common.py:187-292`.
- **Nguyên nhân gốc:** `simulate_trade` chỉ dời SL về `entry ± be_offset` khi chạm `+1.2R` và đóng 100% khối lượng tại `tp_price`, `sl_price` hoặc `TIMEOUT`. Toàn bộ cơ chế `Partial Close 50% + TP Extension`, `Defensive Lock`, và `Trailing Stop` trong `app/lifecycle_contract.py` / `scripts/backtest_live_parity.py` không có mặt.
- **Hướng sửa:** Đồng bộ `simulate_trade` với hợp đồng vòng đời trong `app/lifecycle_contract.py` để điểm số `Net R` / `Expectancy` khi quét `primary_rr` không bị thiên lệch so với `backtest_live_parity.py`.

---

### 1.3. Kiểm toán `scripts/update_smc_params.py`, `scripts/daily_flow_promotion_audit.py` & `app/sl_drift.py`

1. **`scripts/update_smc_params.py` thiếu Open-Position Lock & ghi đĩa trước khi kiểm tra Runtime API (**OPS-03 — BLOCKER**):**
   - Tại `update_params` (`dòng 276-460`) và `update_specialized_flow_params` (`dòng 560-705`), script có gọi `enforce_parity_lock`, nhưng **không gọi `check_open_positions_for_flow`** (khác với MCP `apply_verified_flow_update` trong `tools/radartrading_ops/safe_patch.py:1395-1402`).
   - Khi truyền `--trigger-tf` / `--setup-tf` / `--macro-tf` hoặc đổi tham số, script ghi thẳng xuống SQLite (`paper_symbol_auto_state` / `experimental_flow_configs`) và `configs/flows_seed.json` trước, sau đó mới gửi `POST /api/paper/smc-params` hoặc `/api/paper/experimental-flows/{flow}/config`. Nếu luồng đang giữ vị thế `OPEN` (hoặc API từ chối `HTTP 400/409`), file seed và SQLite đã bị ghi đè trên đĩa, khiến vòng `sync_from_db_if_changed()` mỗi 5 giây nạp cấu hình mới ngay giữa vị thế đang mở!
   - Ngoài ra, ở `main()` dòng `798`, khi gọi `update_specialized_flow_params(...)` từ CLI `--flow`, hàm không truyền tiếp tham số `db_path` / `seed_path` và khi gọi không có `--flow` (`--symbol XAUUSDc`), `enforce_parity_lock(None, "XAUUSDc")` khóa lây toàn bộ symbol kể cả khi chỉ một luồng phụ (`X9`) bị `PARITY_LOCKED`.
   - **Hướng sửa:** Gọi `check_open_positions_for_flow` (fail-closed nếu có lệnh `OPEN` hoặc lỗi đọc DB) ngay đầu `update_params` và `update_specialized_flow_params` trước mọi thao tác ghi SQLite / `flows_seed.json`; ánh xạ đúng `core_slot_flow_id` khi kiểm tra `enforce_parity_lock` cấp symbol.
2. **`scripts/daily_flow_promotion_audit.py` & `app/routine_state.py` & `app/sl_drift.py`:**
   - **Xác nhận đạt chuẩn:** `daily_flow_promotion_audit.py` hoạt động **100% Read-Only** trên các kho SQLite (mở kết nối qua `_connect_ro` mode `ro` trong `app/routine_state.py:216-226`), bao phủ đủ toàn bộ 34 luồng qua `resolve_effective_flow_configs()`, tích hợp `compute_sl_drift_metrics` (`app/sl_drift.py`) để gắn cờ `CREEPING_SL` và chặn `PROMOTE_CANDIDATE` khi trượt SL âm thầm.

---

## Phần 2. Kiểm Toán Monthly Strategy Audit, Liquidity Map & Data Purge

1. **`scripts/monthly_strategy_audit.py`:**
   - **Độ phủ luồng & `origin`:** Nạp danh sách luồng động từ `resolve_effective_flow_configs()` (đủ 34 luồng hiện hành), ánh xạ đúng các mã legacy (`SMC_AUTO -> X1/B1/G1`, `SMC_AUTO_L2 -> X5/E1`) và bảo toàn phân nhóm riêng cho `BOSS` cũng như các lệnh `Manual` / legacy (`B2_LEGACY`, `T1_LEGACY`) trong `load_real_trades` (`dòng 150-245`).
   - **Lưu ý cần vá:** Bị mù dữ liệu phản thực tế `antitrap_shield` cho các sự kiện mới từ `ExperimentalFlowRunner` do thiếu `entry/sl_dist/trap_code` ở `app/experimental_flows.py:2784` (đã nêu tại **OPS-04**), và file `data/tuning/monthly_audit_summary.json` hiện hành cần được chạy tái tạo lại để xóa sổ 71 dòng `TRAP_TEST` cũ.
2. **`scripts/build_daily_liquidity_map.py` & `app/liquidity_context.py` & `app/econ_calendar.py`:**
   - **Xác nhận đạt chuẩn bảo toàn dữ liệu thủ công:**
     - `build_daily_liquidity_map.py:1022-1040` đọc bản đồ cũ, gọi `liquidity_context.merge_preserving_manual_plan(existing_map, payload)` (`app/liquidity_context.py:944-1063`) để giữ nguyên 100% `key_levels` có `"manual": true`, `avoid_zones` có `"manual": true`, `hidden_auto_keys`, và các cửa sổ `news_blackout_windows` / `thin_liquidity_windows` gắn `"manual": true` chưa hết hạn (`end_dt >= ref_now`), đồng thời lưu snapshot PIT vào `data/map_plan_history.jsonl` (tự động tỉa gọn `MAX_HISTORY_RETENTION_DAYS = 120`) và ghi nguyên tử qua file `.tmp` + `os.replace`.
     - `app/econ_calendar.py:249-330` (`refresh_today_events_file`) gộp sự kiện chưa hết hạn (`ev_dt >= cutoff`) cùng mọi sự kiện `"manual": true` chưa hết hạn trong `data/today_events.json`, và khi nguồn lịch ngoài lỗi mạng vẫn giữ nguyên sự kiện hợp lệ hiện có thay vì ghi rỗng.
3. **`scripts/purge_old_data.py` (**OPS-12 — MINOR**):**
   - **An toàn kho dữ liệu chính:** Không xóa nhầm `configs/flows_seed.json`, `data/research/research_journal.jsonl`, `data/config_ledger.jsonl`, `data/map_plan_history.jsonl`, `data/today_events.json`, hay vị thế `OPEN` trong SQLite (chỉ xóa `closed_positions` quá hạn `db_days=180` và giữ nguyên `data/ohlcv/1h, 2h, 4h, 1d` theo `HTF_SKIP`).
   - **Điểm cần sửa (`dòng 206-215, 355-420`):**
     - Các đường dẫn mặc định `"reports"`, `"scratch/vector_mmap"` và `Path(settings.*_dir)` chưa chuẩn hóa qua `ROOT_DIR` khi là đường dẫn tương đối.
     - `purge_old_reports` (`dòng 206-211`) chỉ khớp tiền tố `daily_report_` và `trade_history_`, bỏ qua `tuning_report_YYYY-MM-DD.md` dù `scripts/tuning_run.py:86` gọi `purge_old_reports(reports_dir=str(REPORT_DIR), retention_days=30)` với mục đích dọn báo cáo tuning cũ quá 30 ngày.

---

## Phần 3. Kiểm Toán Agent Bus, Parity Drift Auditor, Tournament Harness, Research Journal, Hooks & MCP Ops Tools

### 3.1. `tools/agent_bus.py`
- **Cơ chế khóa `PARITY_LOCKED` & Cổng bằng chứng `task complete`:** Thiết kế chặt chẽ (khóa tối ưu hóa `autopsy`/`tournament` khi luồng đang `PARITY_LOCKED` tại dòng `2267-2279`; kiểm tra chéo bản ghi mới trong `data/research/research_journal.jsonl` theo `claimed_at`, `kind`, `flows` trước khi cho phép đóng task tại dòng `2340-2410`; ghi file nguyên tử kèm `.bus.lock`).
- **Lỗi cần sửa:**
  1. **Nạp `monthly_flags` bẩn/cũ từ `monthly_audit_summary.json` (`dòng 1975` — OPS-04):** Đưa cảnh báo ảo `-110.90R` từ `TRAP_TEST` lên `digest_latest.json`.
  2. **Sai lệch mô phỏng phản thực tế `gate_stats_14d` (`_load_gate_counterfactuals`, `dòng 884-1010` — OPS-08):**
     - Chỉ đọc nến `15min` từ `data/ohlcv/15min/<SYM>/data.parquet` cho mọi luồng (kể cả luồng scalp `3min`/`5min`).
     - Dùng `start_idx = int(np.searchsorted(t_ms_arr, bar_ms, side="right"))` (`dòng 977`): với lệnh `5min` đóng nến lúc `10:05` (`bar_time = 10:00`), `searchsorted(..., side="right")` trên trục mở nến `15min` nhảy thẳng sang cây `10:15`, **bỏ qua toàn bộ biến động giá từ `10:05` đến `10:15`** (10 phút đầu tiên ngay sau entry, nơi cắn SL sớm xảy ra nhiều nhất!).
     - Áp cứng `TP = 1.5R`, `net_saved_r = saved_sl * 1.0 - clipped_win * 1.5` cho mọi luồng, không có BE `+1.2R`, không cộng spread/slippage, không lọc sự kiện giả lập `TRAP_TEST`/lag bất thường, và không khử trùng lặp `(flow, gate, side, bar_time)` khi `quote_freshness` retry nhiều lần trên cùng một cây nến.
  3. **Thiếu bộ lọc tham số trong `_load_dataset_analytics` (`dòng 783-795` — OPS-10):** Chỉ lọc `swing_left` và `mss_ratio >= displacement_mult` trên `FLOW_<FID>_signals.parquet`, bỏ sót `pen_atr`, `wick_ratio`, `tol`, `pool_score`, `div_valid` và `greedy()`, làm phóng đại `by_session` và `co_entry_overlap` cho các luồng SFP/Divergence (`X5, X6, B5, B8, E1, T1`).

### 3.2. `tools/parity_drift_audit.py` & `app/config_ledger.py` & `app/effective_config.py`
- **Xác nhận đạt chuẩn cao:**
  - Bộ 4 khóa bỏ qua khi băm cấu hình (`NON_STRATEGY_SNAPSHOT_KEYS = frozenset({"db_path", "enabled", "initial_balance", "live_mode", "name"})` trong `app/effective_config.py:18`) đồng bộ 1:1 xuyên suốt `app/config_ledger.py`, `scripts/research_journal.py`, `tools/parity_drift_audit.py`, `tools/agent_bus.py` và `tools/radartrading_ops/safe_patch.py`.
  - Tái dựng cấu hình Point-In-Time (`reconstruct_pit_flow_configs` / `_group_pit_windows` tại `tools/parity_drift_audit.py:553-715`) chia đúng các lát cắt thời gian theo `config_ledger.jsonl` (kèm fallback an toàn sang `research_journal.jsonl` cho giai đoạn trước ledger), warm-up đủ lịch sử nến trước đầu cửa sổ và chỉ giữ lệnh mở trong lát cắt `[win_start, win_end)`.
  - Phân tách chính xác `LOGIC_DRIFT` / `LIFECYCLE_DRIFT` (kích hoạt `PARITY_LOCKED`) với `EXECUTION_SPREAD_DRIFT`, ` RESTART_WARMUP_GAP`, `CONFIG_CHANGE_BOUNDARY`, `INTENTIONAL_LIVE_SHIELD` và `DUAL_MODE_ DIVERGENCE`.

### 3.3. `.agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py` & `ab_compare_manifests.py`
- **`entry_autopsy.py` (**OPS-09 — MAJOR**):**
  - Dòng `252`: `--flows` hardcode mặc định `"X1,X2,X3,X4,X5,X6,X7,X8,B1,B2,B3,B4,B5,B6,B7,J1,G1,G2,E1,E2,E3,T1,O1,O2"` (chỉ 24 luồng, thiếu 10 luồng hiện hành `X9, X10, X11, B8, B9, B10, B11, B12, O3, G4`). Khi chạy `--run-backtest` (`dòng 205`), nó truyền thẳng chuỗi 24 luồng này xuống `scripts/backtest_live_parity.py --flows`, âm thầm bỏ qua 10 luồng mới.
  - Dòng `264`: `if len(wanted) < 24:` khiến mọi lệnh truyền từ 24 đến 33 luồng bị bỏ qua bước lọc `df[df["flow"].isin(wanted)]`.
  - Dòng `33`: `all_tfs = ("1min", "3min", "5min", "9min", "15min", "30min", "1h", "4h")` thiếu `"45min"`, `"2h"`, `"1d"`, làm `atr_map` trả rỗng (`mfe_atr = 0`, `sl_atr = 0`) cho các luồng dùng trigger/setup trên các khung này.
  - **Hướng sửa:** Nạp danh sách luồng động từ `configs/flows_seed.json` (hoặc `resolve_effective_flow_configs()`), thay `len(wanted) < 24` bằng `bool(wanted) and wanted != all_roster_flows`, và bổ sung `"45min", "2h", "1d"` vào `all_tfs` (hoặc quét động các thư mục con trong `data/ohlcv`).
- **`ab_compare_manifests.py` (**OPS-13 — MINOR**):**
  - Đồng bộ cổng `SL_DRIFT` và `start_utc_match` tại dòng `227-240` với `compare_ab_manifests_structured` trong `tools/radartrading_ops/safe_patch.py:287-335` (hoặc gọi trực tiếp hàm dùng chung đó) và trả mã thoát khác `0` khi trượt cổng.

### 3.4. `tools/quant_tournament_harness.py`, `tools/boss_review_harness.py`, `tools/radartrading_mcp.py`, `tools/radartrading_ops/*`, `scripts/research_journal.py`, `tools/agent_hooks.py`, `scripts/shift_left_check.py`
- **`tools/quant_tournament_harness.py`:** Bao phủ đầy đủ 34 luồng + 15 họ `poi_kind` (gồm cả `silver_bullet` `X11`, `ote_confluence` `B12`, `asian_sweep` `J1`, `v_reversal_breakout` `B9`) và chuyển tiếp trọn vẹn 10 tham số `tiered_clear_path_dol` vào `ExperimentalFlowConfig`; khóa chống overfit 5 cổng (Walk-Forward H1/H2, Plateau lân cận, Rejected Expectancy < 0, Marginal Value, SL Drift) hoạt động chuẩn xác.
- **`tools/radartrading_mcp.py` & `tools/radartrading_ops/safe_patch.py` & `roster_ssot.py`:**
  - `apply_verified_flow_update` kiểm tra đầy đủ 3 chốt chặn trước khi ghi: (1) `PARITY_LOCKED` trên Agent Bus, (2) `check_open_positions_for_flow` trên tất cả SQLite DB (fail-closed), (3) 5 cổng A/B manifest + `candidate_config_hash` khớp cấu hình mục tiêu; đồng bộ nguyên tử cả 3 tầng (`flows_seed.json`, SQLite override, `config_ledger.jsonl`) kèm rollback tự động nếu bước sau lỗi và tự rebuild Agent Bus digest.
  - `roster_ssot.py` sinh bảng roster động trực tiếp từ `configs/flows_seed.json` (đủ 34 luồng), không còn hằng số danh sách 32 luồng cũ.
- **`tools/radartrading_ops/boss_ops.py:508-512` (**OPS-11 — MINOR**):**
  - Cần đồng bộ logic bóc `origin_flow_id` / `WATCH(...)` / `MANUAL(...)` và lọc tiền tố `WATCH:` / `MANUAL:` / `REPLAY:` / `PIT:` khi tách `pos_id` từ `signal_id` giống hệt `tools/agent_bus.py:1215-1226`.
- **`scripts/research_journal.py`, `tools/agent_hooks.py`, `scripts/shift_left_check.py`:**
  - `research_journal.py` kiểm tra fail-closed danh sách luồng từ `flows_seed.json`, bắt buộc `--params-proven` khi `ADOPTED`, chụp `config_snapshot` + `config_hash` chuẩn `app/effective_config.py`, và kiểm tra `drift` chính xác.
  - `agent_hooks.py` xử lý an toàn đường dẫn Windows (`casefold`, dấu `\` và `/`), chặn lệnh hủy dữ liệu, chặn ghi comment/docstring qua hook `PostToolUse`, và nhắc ghi `research_journal.py add` qua hook `Stop`.
  - `shift_left_check.py` hoạt động tốt; lưu ý 4 file cũ (`scripts/tuning_report.py`, `scripts/tuning_run.py`, `app/routine_state.py`, `app/tuning_journal.py`) còn sót comment/docstring lịch sử (**OPS-14 — MINOR**) cần dọn sạch khi chạm tới các file này ở Pha sửa code.

---

## Thứ Tự Ưu Tiên Xử Lý Đề Xuất Cho Pha Sửa Code

1. **Ưu tiên P0 (Chặn rủi ro vận hành & sai lệch cấu hình trực tiếp):**
   - Vá **OPS-03** trong `scripts/update_smc_params.py` (thêm `check_open_positions_for_flow` fail-closed trước mọi thao tác ghi đĩa; sửa khóa `enforce_parity_lock` theo `core_slot_flow_id`).
   - Vá **OPS-04** (`app/experimental_flows.py:2784`, `app/tuning_journal.py:85`, `tools/agent_bus.py:1975`) và chạy tái tạo `monthly_audit_summary.json` để xóa sạch cảnh báo ảo `-110.90R` từ `TRAP_TEST`.
2. **Ưu tiên P1 (Khôi phục Parity 1:1 cho Tuning Pipeline & Agent Bus Counterfactuals):**
   - Vá **OPS-01, OPS-02, OPS-05, OPS-06, OPS-07** trong `scripts/tuning_build_dataset.py` (nâng `BUILDER_VERSION = 33`, dùng `compute_flow_config_hash` cho `signature`, tích hợp `MarketContext`, đồng bộ `smc_poi_stack`, sửa lưới `RR_LEVELS` của `tiered_clear_path_dol`, sửa khóa sớm `X11`/`B12` + RMA ATR + cổng `X7` + thứ tự lọc `B5/T1`, thống nhất quét 34 luồng không xung đột cooldown với legacy symbol scan) và đồng bộ vòng đời `simulate_trade` trong `scripts/tuning_common.py`.
   - Vá **OPS-08** trong `tools/agent_bus.py:_load_gate_counterfactuals` và **OPS-09** trong `.agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py`.
3. **Ưu tiên P2 (Dọn dẹp & hoàn thiện đồng bộ phụ trợ):**
   - Vá **OPS-10, OPS-11, OPS-12, OPS-13, OPS-14** (`agent_bus.py:_load_dataset_analytics`, `boss_ops.py`, `purge_old_data.py`, `ab_compare_manifests.py`, và dọn comment/docstring lịch sử).

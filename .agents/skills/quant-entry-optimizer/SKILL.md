---
name: quant-entry-optimizer
description: >-
  Workflow và bộ công cụ của Chuyên viên Định lượng Tài chính / SMC (Quant SMC Entry Optimizer) cho hệ thống AutoTrading RadarTrading 24 luồng. Kích hoạt skill này bất cứ khi nào người dùng yêu cầu phân tích lệnh thua, chẩn đoán điểm rò rỉ lợi nhuận, tối ưu hóa điểm vào lệnh (entry), nâng cao Profit Factor (PF) và Winrate, giảm tỷ lệ cắn SL sớm, hoặc kiểm định bộ lọc chiến lược/rủi ro mới cho bất kỳ mã hay luồng nào trong hệ thống.
---

# Quant SMC Entry Optimizer — Quy trình Chuyên viên Định lượng RadarTrading

Skill này biến trợ lý AI thành **Chuyên viên Định lượng Vi cấu trúc Thị trường & SMC** làm việc trực tiếp trên dữ liệu Tick/OHLCV và 24 luồng giao dịch của dự án, tuân thủ tuyệt đối hiến pháp [AGENTS.md](../../../AGENTS.md).

## Nguyên tắc Bất biến

1. **Backtest-First & 100% Read-Only khi Chẩn đoán:** Tuyệt đối không sửa trực tiếp vào `app/` hay SQLite (`data/*.sqlite3`) khi chưa qua đủ 4 bước: *Giải phẫu X-Quang MAE/MFE ➔ Kiểm định Lý thuyết SMC ➔ Đối chứng A/B trên `scratch/` ➔ Vượt cổng Chống Overfit*.
2. **Không viết comment trong code Python:** Mọi script thử nghiệm trong `scratch/` hoặc khi áp dụng vào `app/` và `scripts/` đều không được chứa comment `#` hoặc docstring giải thích (theo Mục 1 `AGENTS.md`).
3. **Không dùng LLM phán đoán cảm tính trong luồng khớp lệnh runtime:** Mọi cải tiến Entry phải quy đổi thành quy tắc định lượng nhân quả (`100% deterministic`, không look-ahead) để đồng bộ `1:1` giữa `app/` và `scripts/backtest_live_parity.py`.

---

## Quy trình 5 Bước Tối ưu Hóa Entry (Tăng PF & Winrate)

### Bước 1: Chụp X-Quang Điểm Vào Lệnh & Giải phẫu Lệnh Thua (`entry_autopsy.py`)

Không đoán mò nguyên nhân thua lỗ. Chạy công cụ giải phẫu [entry_autopsy.py](./scripts/entry_autopsy.py) trên manifest backtest sẵn có hoặc kích hoạt backtest trực tiếp ra `scratch/autopsy_runs/`:

```powershell
# Cách 1: Chạy backtest Live-Parity mới cho mã/luồng mục tiêu rồi giải phẫu ngay
.venv\Scripts\python.exe .agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py --run-backtest --symbols XAUUSDc --flows X1,X5 --days 45

# Cách 2: Giải phẫu trực tiếp trên một file manifest run_*.json đã có
.venv\Scripts\python.exe .agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py --manifest scratch/btc_all/run_xxxx.json --flows B1
```

Đọc kỹ 4 nhóm chẩn đoán từ kết quả xuất ra:
1. **Phân loại Nhân quả Lệnh `SL` (4 Bệnh lý Vi cấu trúc):**
   - `STOP_HUNT_INDUCEMENT`: Lệnh bị quét vượt SL nông (`<= 0.75R`) rồi đảo chiều chạy vượt `+1.0R` từ Entry gốc trong `12h`.
   - `DEEP_EARLY_ENTRY`: Lệnh vào quá sớm ở mép nông, giá quét sâu `> 0.75R` xuống POI dưới mới đảo chiều về `+1.0R`.
   - `GIVEBACK_OPPOSING_BARRIER`: Điểm vào đúng hướng (`MFE >= +0.65R`) nhưng hụt hơi trước mốc `+1.2R` BE / `85% TP` rồi quay đầu cắn SL.
   - `WRONG_BIAS_OR_CHASE`: Đi ngược xu hướng từ đầu (`MFE < +0.65R`) và không hồi phục sau khi cắn SL.
2. **Đối xứng `BUY ↔ SELL`:** Phát hiện lệch hiệu suất một chiều do cấu trúc xu hướng hoặc lỗi bất đối xứng điều kiện.
3. **Phân rã theo Phiên UTC (`Asia / London / NY / Rollover`), Loại POI (`note`) và Vòng đời thoát lệnh (`lifecycle_note`).**
4. **Độ ổn định `Half-1 vs Half-2`, Độ dốc Suy thoái SL theo Chuỗi Ngày (`Rolling SL Drift / Tail Creep`) và `Tick-Exact vs OHLC-Fallback`:** Kiểm tra `Prior -> Tail SL%`, `Slope (%/active_day)`, `Roll3 SL%` và chuỗi SL cuối kỳ (`TailStreak`) để phát hiện sớm hiện tượng cắn SL dày dần từng ngày dù tổng `PF` cả kỳ vẫn dương.

Tra cứu bảng ánh xạ **Bệnh lý ➔ Cơ chế SMC ➔ Giải pháp kỹ thuật** trong [smc_entry_playbook.md](./references/smc_entry_playbook.md).

---

### Bước 2: Thẩm định Cổng Lý thuyết Học thuật & SMC (`First-Principles Gate`)

Trước khi viết thử nghiệm bất kỳ bộ lọc hay thay đổi Entry nào, tự kiểm tra đủ 4 câu hỏi (Mục `2.1` `AGENTS.md`):
1. **Vi cấu trúc thị trường:** Điều kiện này phản ánh hành vi hấp thụ thanh khoản, bẫy Inducement hay cạn kiệt xung lực tổ chức nào? (Cấm đặt ngưỡng số học chỉ để né vài lệnh thua cá biệt).
2. **Ngữ nghĩa `Wick` ≠ `Body Close`:** Râu nến là quét/thăm dò thanh khoản (`Sweep / Rejection`); thân nến đóng cửa mới là chấp nhận giá/phá cấu trúc (`Acceptance / Invalidation`). Không dùng râu nến đơn lẻ để hủy mốc thanh khoản/POI khi chưa có thân nến đóng phá vỡ.
3. **Điểm mù chuyển tiếp:** Liệu nhịp nhử đầu tiên chưa đủ điều kiện vào lệnh có vô tình xóa mất đáy/đỉnh cũ trong khi đáy/đỉnh mới chưa đủ `swing_left` nến xác nhận (làm lọt lưới mô hình *Double-Sweep*) không?
4. **Đối xứng & Nhất quán:** Logic `BUY` và `SELL` phải đối xứng hoàn toàn và dùng chung các hàm chuẩn trong `app/smc_strategy.py`.

---

### Bước 3: Thử nghiệm Cô lập trong `scratch/` (Không chạm `app/`)

Dựng script thử nghiệm trong `scratch/` bằng cách nạp `scripts/backtest_live_parity.py` và xuất 2 hồ sơ manifest bất biến:
- `scratch/<ten_thi_nghiem>/baseline/run_*.json`
- `scratch/<ten_thi_nghiem>/candidate/run_*.json`

Khi khảo sát tham số số học, luôn quét tối thiểu **3–5 điểm lân cận** (ví dụ `[0.25, 0.35, 0.50, 0.65]`) trên cùng một `start_utc` để kiểm tra vùng phẳng (`Plateau`), tránh chọn đỉnh nhọn đơn lẻ.

---

### Bước 4: Chấm điểm Đối chứng A/B & Chống Overfit (`ab_compare_manifests.py`)

Chạy công cụ đối chứng [ab_compare_manifests.py](./scripts/ab_compare_manifests.py) để so sánh `Baseline` và `Candidate`:

```powershell
.venv\Scripts\python.exe .agents/skills/quant-entry-optimizer/scripts/ab_compare_manifests.py --baseline scratch/<exp>/baseline/run_a.json --candidate scratch/<exp>/candidate/run_b.json --flows B1
```

Một phương án nâng cấp Entry **chỉ được khuyến nghị áp dụng** khi vượt đồng thời cả 5 tiêu chuẩn:
- `Net R` tăng rõ rệt và `PF` tăng (hoặc giữ PF cao kèm giảm sâu `MaxDD`).
- **Tập lệnh bị bộ lọc loại bỏ có kỳ vọng âm (`Rejected Expectancy < 0`):** Số `Saved SL` lớn hơn phần `Clipped Win` tính theo `R`.
- **Walk-Forward ổn định & Không phát sinh suy thoái SL cuối kỳ (`No New Tail SL Creep`):** Cả `Half-1` lẫn `Half-2` đều không sụp đổ hoặc đảo chiều âm nặng, đồng thời ứng viên không làm phát sinh cờ `CREEPING_SL_ALERT` ở đuôi cửa sổ.
- **Tham số nằm trên vùng phẳng (`Plateau`):** Các mốc lân cận cùng mang lại cải thiện dương.
- **Đóng góp biên (`Marginal Value`) dương:** Nếu kết hợp 2 điều kiện, từng điều kiện riêng lẻ phải có giá trị thực, không gánh hộ điều kiện thừa.

Nếu số liệu âm hoặc đánh đổi bất lợi: giữ nguyên code `100%`, trình bày bảng so sánh minh bạch để người dùng quyết định.

---

### Bước 5: Đồng bộ 1:1, Kiểm tra Automations & Khóa chặt bằng Unit Tests

Chỉ sau khi phương án thắng rõ ràng (hoặc được người dùng duyệt áp dụng):
1. **Đồng bộ Live ↔ Backtest 1:1:** Cập nhật khớp từng nhánh logic giữa `app/` (`smc_auto.py`, `experimental_flows.py`, `smc_strategy.py`, `smc_risk.py`, `app/configs/*`) và `scripts/backtest_live_parity.py`.
2. **Rà soát 3 Scheduled Automations & Dọn dẹp:** Kiểm tra `scripts/tuning_*.py`, `scripts/build_daily_liquidity_map.py`, `scripts/monthly_strategy_audit.py` và các luồng phụ trợ theo Mục `3.2` & `3.3` `AGENTS.md`.
3. **Viết & Chạy Full Test Liên Quan:** Bổ sung unit test khóa chặt cả nhánh cho qua, nhánh chặn, biên (`boundary`), đối xứng `BUY ↔ SELL` và chạy `unittest` đầy đủ theo bảng ánh xạ Mục `4.3` `AGENTS.md`.

---

## Bộ Công cụ MCP (`radartrading-ops-mcp`) & Multi-Agent Quant Tournament Harness

Khi tối ưu hóa một hoặc nhiều luồng đồng thời, ưu tiên sử dụng **Local MCP Server** (`tools/radartrading_mcp.py`, cũng có thể gọi qua `--cli <tool_name> --args '<json>'`) và **Quant Tournament Harness** (`tools/quant_tournament_harness.py`) để đảm bảo chuẩn SSOT, chống tràn RAM và khóa chặt 5 cổng chống overfit:

### 1. Sáu Công cụ MCP Chuẩn SSOT (`radartrading-ops-mcp`)
- `radartrading_get_roster_ssot`: Tra cứu hợp nhất cấu hình 3 tầng (`code_default` ➔ `json_seed` ➔ `sqlite_override`), vị thế mở, hiệu suất ngày và chỉ số trượt SL 30 ngày (`sl_drift_30d`, lọc nhanh qua `only_creeping_sl: true`) của 24 luồng.
- `radartrading_check_open_positions`: Kiểm tra khóa vị thế `OPEN` trên cả `paper_trading.sqlite3` lẫn DB Paper cô lập của luồng.
- `radartrading_evaluate_graduation_gates`: Chấm cổng tốt nghiệp `PAPER ⇄ LIVE` (`PROMOTE_TO_LIVE`, `KEEP_LIVE`, `DEMOTE_TO_PAPER`, `KEEP_PAPER`), tự động chặn thăng hạng `PROMOTE_TO_LIVE` khi luồng dính `CREEPING_SL_ALERT`.
- `radartrading_inspect_trade_xray`: Chụp X-Quang nhân quả (`0 look-ahead`) nến đa khung, thiên kiến cấu trúc, khoảng cách EMA21, OB ngược chiều và `sl_pathology` quanh lệnh thua.
- `radartrading_run_parity_drift_audit`: Đối chiếu khớp lệnh thực tế trên 25 file SQLite với manifest `backtest_live_parity.py` theo 5 nhóm sai lệch.
- `radartrading_apply_verified_update`: Ghi cấu hình đồng bộ 2 tầng (SQLite + JSON Seed) có khóa `Open-Position Lock` và cổng chống overfit A/B 5 tiêu chí (gồm cả cổng cứng `no_new_tail_sl_creep`).

### 2. Điều phối Tối ưu Hóa Đa Luồng bằng `tools/quant_tournament_harness.py`
```powershell
# Pha 1 (Scout): Chọn top k luồng cần tối ưu hóa (theo Net R, PF, MaxDD, SL Pathology >= 40%) và chia gói theo 8 họ POI
.venv\Scripts\python.exe tools/quant_tournament_harness.py scout --manifest data/backtest_runs/run_baseline.json --top 6 --tournament-id tour_01

# Pha 2 (Run-Grid): Quét lưới >= 3-5 điểm lân cận trên cùng start_utc với Memory-Aware Semaphore (giữ >= 2.5GB headroom, 1..5 workers)
.venv\Scripts\python.exe tools/quant_tournament_harness.py run-grid --spec scratch/tournaments/tour_01/grid_spec.json

# Pha 3 (Referee): Chấm điểm 5 cổng gồm cả Plateau Gate (>= 3 điểm lân cận liên tiếp dương, tự loại REJECTED_SPIKE)
.venv\Scripts\python.exe tools/quant_tournament_harness.py referee --baseline data/backtest_runs/run_baseline.json --grid-dir scratch/tournaments/tour_01/grid --flows X2
```

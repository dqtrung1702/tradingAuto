# Báo cáo review kiến trúc, code và liên kết logic

- **Ngày:** 2026-12-17
- **Phạm vi:** `app/`, `scripts/`, `tools/`, `configs/`, `tests/`, tài liệu kiến trúc và các điểm nối Live/Paper/Backtest.
- **Phương pháp:** đọc call sites và chữ ký hàm, rà soát nguồn cấu hình, truy vết override, kiểm tra các vòng đời lệnh, compileall và full unittest.
- **Trạng thái xử lý:** Đã xử lý các lỗi có bằng chứng trực tiếp; các sai lệch chiến lược chưa đủ dữ liệu để thay đổi ngưỡng được giữ lại và ghi rõ ở mục 13.

## 1. Tóm tắt điều hành

Hệ thống có nhiều lớp bảo vệ tốt và test bao phủ khá rộng, nhưng đang có rủi ro kiến trúc đáng kể do cấu hình tồn tại đồng thời ở code default, JSON legacy, SQLite override, state runtime và các tham số hard-code trong backtest. Hai engine lớn nhất cũng lặp lại nhiều logic với script parity nên chi phí giữ đồng bộ cao.

Mức ưu tiên tổng hợp:

| Mức | Số finding | Ý nghĩa |
|---|---:|---|
| Critical | 0 | Chưa thấy bằng chứng chắc chắn về lỗi làm mất kiểm soát tài khoản |
| High | 4 | Có thể làm sai kết quả vận hành/backtest hoặc làm routine concurrent thất bại |
| Medium | 7 | Làm tăng nguy cơ drift, khó chẩn đoán hoặc giảm khả năng bảo trì |
| Low | 3 | Nợ kỹ thuật/tài liệu/hiệu quả cần dọn |

## 2. Findings cần xử lý trước

### H-01 — Full suite đang FAIL/ERROR ở task queue concurrent

- **Severity:** High
- **Vị trí:** [tools/task_queue.py:21](../tools/task_queue.py:21), [tools/task_queue.py:42](../tools/task_queue.py:42), [tests/test_task_queue.py:148](../tests/test_task_queue.py:148), [tests/test_task_queue.py:220](../tests/test_task_queue.py:220)
- **Bằng chứng:** `python -m unittest discover -s tests -p "test_*.py"` chạy 323 test, kết quả `FAILED (failures=1, errors=1)`. `test_dag_claim_verification_gates_and_markdown_sync` nhận return code 1 khi claim; test concurrent nhận stdout rỗng nên `json.loads()` phát sinh `JSONDecodeError`.
- **Nguyên nhân có khả năng cao:** `_AtomicFileLock` chỉ chờ 10 giây. Nhiều subprocess cùng claim sẽ giữ lock trong lúc đọc/ghi state và đồng bộ Markdown; subprocess chờ quá hạn sẽ ném `TimeoutError` ra ngoài, không trả JSON lỗi ổn định.
- **Tác động:** routine claim task có thể thất bại ngẫu nhiên dưới tải; contract CLI “stdout/stderr là JSON” không còn đúng khi exception thoát ngoài; automation có thể hiểu sai trạng thái.
- **Đề xuất:** giữ lock section tối thiểu; bổ sung retry/backoff và xử lý `TimeoutError` thành JSON có mã trạng thái rõ ràng; dùng lock IPC có timeout phù hợp hoặc SQLite transaction cho queue; thêm test concurrent lặp lại nhiều vòng và kiểm tra cả stdout/stderr.

### H-02 — Nhiều nguồn cấu hình có precedence phức tạp, dễ tạo drift

- **Severity:** High
- **Vị trí:** [app/experimental_flows.py:152](../app/experimental_flows.py:152), [app/experimental_flows.py:181](../app/experimental_flows.py:181), [app/experimental_flows.py:222](../app/experimental_flows.py:222), [app/experimental_flows.py:3039](../app/experimental_flows.py:3039), [scripts/backtest_live_parity.py:412](../scripts/backtest_live_parity.py:412)
- **Bằng chứng:** flow có default trong `DEFAULT_EXPERIMENTAL_FLOWS`, JSON `experimental_flows_config.json`/`btc_flows_config.json`/`extra_flows_config.json`, override `experimental_flow_configs` trong SQLite, và state runtime. Loader định nghĩa precedence DB → JSON → default, trong khi manager có nhánh `_use_db_config` và seed DB riêng.
- **Tác động:** cùng một flow có thể chạy với giá trị khác nhau tùy entry point, thời điểm seed DB hoặc DB đang chứa row cũ; backtest có thể đọc snapshot khác live. Các giá trị như `live_mode`, `db_path`, SL/TP và timeframe có nguy cơ bị override ngoài nơi người vận hành kiểm tra.
- **Đề xuất:** chọn một SSOT runtime; các nguồn khác chỉ là input migration. Tạo resolver duy nhất trả về `effective_config`, kèm source từng field (`default/json/sqlite/runtime`), version/hash và log khi precedence thay đổi. Backtest phải dùng chính resolver này và fail-closed khi config không hợp lệ.

### H-03 — Live và Backtest chứa hai implementation lớn của cùng lifecycle

- **Severity:** High
- **Vị trí:** [app/live_trading.py:1912](../app/live_trading.py:1912), [app/smc_risk.py:116](../app/smc_risk.py:116), [app/smc_risk.py:394](../app/smc_risk.py:394), [scripts/backtest_live_parity.py:743](../scripts/backtest_live_parity.py:743), [scripts/backtest_live_parity.py:912](../scripts/backtest_live_parity.py:912), [scripts/backtest_live_parity.py:949](../scripts/backtest_live_parity.py:949)
- **Bằng chứng:** lifecycle BE, partial close, defensive lock, TP extension và trailing được gọi trong live, nhưng script parity có state machine và các ngưỡng/nhánh mô phỏng riêng. Các hằng số `1.2R`, `85%`, `50%`, `38%` xuất hiện ở nhiều lớp.
- **Tác động:** một thay đổi nhỏ ở live có thể không được phản ánh vào parity; kết quả backtest và quyết định promotion có thể sai. Test hiện tại chứng minh được nhiều nhánh, nhưng chưa loại bỏ rủi ro drift giữa hai implementation.
- **Đề xuất:** tách lifecycle thành pure transition functions dùng chung cho live/paper/backtest; adapter chỉ cung cấp tick, execution và persistence. Tạo contract test chạy cùng input tick cho cả ba adapter, kiểm tra event sequence chứ không chỉ outcome cuối.

## 3. Findings về cấu hình, tham số và call graph

### M-01 — Default tham số bị lặp trong model, constructor và initialize

- **Severity:** Medium
- **Vị trí:** [app/smc_auto.py:158](../app/smc_auto.py:158), [app/smc_auto.py:341](../app/smc_auto.py:341), [app/smc_auto.py:378](../app/smc_auto.py:378), [app/smc_auto.py:473](../app/smc_auto.py:473)
- **Bằng chứng:** `displacement_mult=0.5`, `min_wick_body_ratio=1.2`, `buffer_atr_mult=0.8`, `swing_left=2` xuất hiện ở dataclass/state, thuộc tính engine và fallback initialize.
- **Tác động:** sửa một default nhưng quên nơi khác sẽ tạo hành vi khác giữa state mới, state cũ và engine mới; đặc biệt biểu thức `value or default` biến giá trị 0 hợp lệ thành default.
- **Đề xuất:** đưa defaults vào một schema duy nhất; phân biệt `None` với `0`; validate kiểu/range tại boundary và serialize effective values.

### M-02 — `get_plan_profile()` gọi loader override hai lần trong một biểu thức

- **Severity:** Medium
- **Vị trí:** [app/configs/plan_profiles.py:276](../app/configs/plan_profiles.py:276)
- **Bằng chứng:** `overrides = _load_plan_overrides().get(...) or _load_plan_overrides().get(...)`.
- **Tác động:** đọc mtime/cache hai lần, làm logic khó đọc và tạo race nhỏ nếu file override bị thay đúng giữa hai lần gọi; không cần thiết vì loader đã cache.
- **Đề xuất:** gán `all_overrides = _load_plan_overrides()` một lần rồi tra cứu trên cùng snapshot.

### M-03 — Legacy/config DB loader nuốt lỗi và trả fallback im lặng

- **Severity:** Medium
- **Vị trí:** [app/experimental_flows.py:171](../app/experimental_flows.py:171), [app/experimental_flows.py:202](../app/experimental_flows.py:202), [app/experimental_flows.py:205](../app/experimental_flows.py:205)
- **Bằng chứng:** JSON parse, SQLite connect/query và parse từng row đều có `except Exception`/`continue`/`return {}`.
- **Tác động:** config hỏng, schema sai hoặc DB bị khóa có thể bị diễn giải như “không có override”, khiến flow chạy bằng default mà operator không biết; đây là fail-open đối với tham số chiến lược.
- **Đề xuất:** log structured kèm flow/file/source; phân loại lỗi recoverable; production nên fail-closed hoặc đánh dấu `configuration_degraded=True` và chặn thay đổi mode.

### M-04 — Có nhiều đường dẫn DB và cách chọn mode live/paper

- **Severity:** Medium
- **Vị trí:** [app/experimental_flows.py:338](../app/experimental_flows.py:338), [app/experimental_flows.py:376](../app/experimental_flows.py:376), [app/config.py:88](../app/config.py:88), [scripts/backtest_live_parity.py:3251](../scripts/backtest_live_parity.py:3251)
- **Bằng chứng:** flow default tự khai báo `db_path`, settings có `paper_db_path`, parity tự resolve isolated/legacy DB, đồng thời `live_mode` có default riêng theo flow.
- **Tác động:** dễ đọc nhầm DB, seed nhầm open-position/cooldown hoặc so sánh live với sai kho lịch sử.
- **Đề xuất:** một `FlowStorageIdentity` duy nhất gồm symbol/flow/mode/path; cấm caller tự ghép filename; kiểm tra collision và ghi manifest identity vào mỗi trade/backtest.

### M-05 — Các module lõi quá lớn, coupling cao

- **Severity:** Medium
- **Bằng chứng:** [app/smc_auto.py](../app/smc_auto.py) khoảng 265k bytes, [scripts/backtest_live_parity.py](../scripts/backtest_live_parity.py) khoảng 193k bytes, [app/experimental_flows.py](../app/experimental_flows.py) khoảng 155k bytes, [app/live_trading.py](../app/live_trading.py) khoảng 121k bytes.
- **Tác động:** review và thay đổi một gate cần đọc nhiều context; khó cô lập test; tăng xác suất một sửa đổi local làm ảnh hưởng flow khác.
- **Đề xuất:** tách theo boundary: signal detection, risk sizing, lifecycle transitions, persistence, orchestration. Giữ public interfaces nhỏ và typed protocol cho market data/executor/store.

### M-06 — Có nhiều `except Exception`/`pass` tại các boundary dữ liệu và vận hành

- **Severity:** Medium
- **Vị trí tiêu biểu:** [app/main.py:100](../app/main.py:100), [app/experimental_flows.py:142](../app/experimental_flows.py:142), [app/liquidity_context.py:196](../app/liquidity_context.py:196), [app/live_trading.py:719](../app/live_trading.py:719), [scripts/backtest_live_parity.py:615](../scripts/backtest_live_parity.py:615)
- **Bằng chứng:** nhiều nhánh bắt mọi exception rồi `pass`, đặc biệt trong loading, sync, fallback và parity data.
- **Tác động:** mất nguyên nhân gốc; một lỗi dữ liệu có thể bị biến thành “không có dữ liệu” hoặc fallback, làm sai chẩn đoán và số liệu.
- **Đề xuất:** chỉ bắt exception cụ thể; luôn ghi event/error code, context symbol/flow/time; phân biệt “không có dữ liệu”, “dữ liệu lỗi” và “không kết nối”.

## 4. Findings về SMC/parity và tính nhất quán

### H-04 — Chưa có bằng chứng audit parity trên dữ liệu vận hành hiện tại

- **Severity:** High
- **Vị trí:** [tools/parity_drift_audit.py](../tools/parity_drift_audit.py), [scripts/backtest_live_parity.py](../scripts/backtest_live_parity.py), [app/smc_auto.py](../app/smc_auto.py), [app/experimental_flows.py](../app/experimental_flows.py)
- **Bằng chứng:** unit tests của parity có cả PASS và ALERT fixture, nhưng trong lần audit này chưa chạy được audit 24h/7 ngày trên DB/manifest vận hành để kết luận `LOGIC_PARITY_ALERT=0` ngoài fixture.
- **Tác động:** chưa thể khẳng định live/paper/backtest đang 1:1; không nên dùng review này làm căn cứ thay đổi filter, SL/TP hoặc entry.
- **Đề xuất:** chạy parity auditor read-only với manifest gần nhất và toàn bộ DB; lưu report JSON/MD; phân loại mọi `EXECUTION_COST_DRIFT`, `LIFECYCLE_DRIFT`, `BT_ONLY_UNEXPLAINED`, `DB_ONLY_UNEXPLAINED` trước khi sửa strategy.

### M-07 — Nguy cơ bất đối xứng do nhiều flow có logic riêng và tham số riêng

- **Severity:** Medium
- **Vị trí:** [app/experimental_flows.py:944](../app/experimental_flows.py:944), [scripts/backtest_live_parity.py:1532](../scripts/backtest_live_parity.py:1532), các hàm `backtest_*_flow` trong [scripts/backtest_live_parity.py](../scripts/backtest_live_parity.py)
- **Bằng chứng:** mỗi POI family có runner/backtest path riêng; nhiều tham số có default khác nhau (`max_chase`, `buffer`, `min_wick`, `failed_pool_cooldown_hours`).
- **Tác động:** cùng một khái niệm SMC có thể được diễn giải khác giữa BUY/SELL hoặc giữa flow; việc điều chỉnh một family không tự động cập nhật family khác.
- **Đề xuất:** chuẩn hóa primitive SMC dùng chung (closed-bar, sweep, body acceptance, invalidation, session gate); mỗi flow chỉ cung cấp policy tham số; thêm property tests BUY↔SELL và test không dùng nến chưa đóng.

## 5. Findings về bảo trì/tài liệu

### L-01 — Tài liệu kiến trúc có nguy cơ lệch hiện trạng

- **Severity:** Low
- **Vị trí:** [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md), [AGENTS.md](../AGENTS.md)
- **Bằng chứng:** tài liệu mô tả topology và số lượng flow/các lớp theo cách khái quát, trong khi implementation hiện có thêm lớp resolver override, isolated DB, parity tools và task queue. Một số chi tiết cần được generate/verify từ code thay vì giữ thủ công.
- **Tác động:** người mới có thể dựa vào sơ đồ sai để sửa nhầm module hoặc bỏ qua nguồn cấu hình.
- **Đề xuất:** thêm bảng runtime entrypoint → service → store → config source; ghi rõ precedence và ownership; cập nhật sau mỗi thay đổi kiến trúc.

### L-02 — Tuân thủ quy ước “không comment/docstring trong code” không nhất quán

- **Severity:** Low
- **Vị trí tiêu biểu:** [app/smc_auto.py:4966](../app/smc_auto.py:4966), [app/live_trading.py:1948](../app/live_trading.py:1948), nhiều module `app/` và `scripts/`.
- **Bằng chứng:** code vẫn có comment/docstring mô tả logic, trong khi AGENTS.md quy định không viết comment hoặc giải thích trong code. Đây là vấn đề quy ước, không phải lỗi runtime.
- **Tác động:** policy enforcement/task queue có thể từ chối output mới; quy ước hiện tại không phản ánh code hiện hành.
- **Đề xuất:** quyết định rõ policy: hoặc cho phép docstring kỹ thuật hữu ích, hoặc migrate policy checker và code theo một chuẩn thống nhất; không áp dụng tự động xóa comment trong vùng strategy/risk.

### L-03 — Không có Ruff/lint baseline trong môi trường kiểm thử

- **Severity:** Low
- **Bằng chứng:** compileall PASS nhưng Ruff không được cài; vì vậy chưa có kết luận về unused import, complexity, typing hoặc lỗi style.
- **Đề xuất:** khóa toolchain lint trong `requirements-dev.txt`, chạy lint trong CI với cấu hình cố định; tách lint blocking khỏi format-only.

## 6. Kết quả kiểm thử và kiểm chứng — snapshot vòng 1

Các số liệu dưới đây là snapshot của vòng audit ban đầu. Kết quả cập nhật trên working tree hiện tại được ghi tại [Phụ lục review vòng 2](#9-phụ-lục-review-vòng-2--2026-12-17).

| Kiểm tra | Kết quả |
|---|---|
| Compile toàn bộ `app scripts tools tests` | PASS |
| Full unittest `discover -s tests -p "test_*.py"` | FAIL: 323 test, 1 failure, 1 error |
| Test failure | `test_task_queue.TaskQueueUnitTests.test_dag_claim_verification_gates_and_markdown_sync` |
| Test error | `test_task_queue.TaskQueueUnitTests.test_concurrent_claims_never_assign_duplicate_tasks_and_reclaim_works` |
| Ruff | Chưa chạy: chưa cài trong môi trường |
| Backtest A/B | Không thực hiện vì yêu cầu là audit, không đề xuất/sửa strategy |
| Parity audit trên dữ liệu vận hành | Chưa thực hiện; cần manifest/DB scope xác định và chạy read-only |

## 7. Thứ tự khắc phục đề xuất

1. Sửa và khóa contract concurrent của `task_queue`; lặp test stress trước khi dùng queue cho automation.
2. Chuẩn hóa `effective_config`/precedence và storage identity; xuất config hash/source vào runtime và backtest manifest.
3. Chạy parity drift audit 24h/7 ngày trên dữ liệu thật; điều tra mọi logic alert trước khi thay đổi chiến lược.
4. Hợp nhất lifecycle transition dùng chung Live/Paper/Backtest.
5. Tách module lớn theo boundary và bổ sung contract/property tests.
6. Chuẩn hóa logging lỗi và cập nhật tài liệu kiến trúc/CI lint.

## 8. Phần chưa thể kết luận

- Chưa kết luận một filter/threshold SMC cụ thể là sai hoặc có lợi vì chưa chạy A/B backtest, walk-forward, plateau và rejected-expectancy trên cùng dataset.
- Chưa kết luận có look-ahead trong toàn bộ flow; cần audit từng hàm `backtest_*_flow` và kiểm tra causal cutoff trên manifest dữ liệu thực.
- Chưa thay đổi code/SQLite vì AGENTS.md yêu cầu backtest-first trước mọi thay đổi strategy/risk.

## 9. Phụ lục review vòng 2 — 2026-12-17

### 9.1. Kết quả kiểm chứng mới

Vòng review này được thực hiện trên working tree hiện tại, không giả định các thay đổi chưa commit đã hoàn tất.

| Kiểm tra | Kết quả mới | Đánh giá |
|---|---|---|
| `compileall app scripts tools tests` | PASS | Không phát hiện lỗi cú pháp/bytecode |
| Test liên quan parity/risk/liquidity/paper | 105/105 PASS | Các vùng này chưa phát sinh regression trong bộ test đã chọn |
| Full unittest | 331 test, 3 failures, 2 errors | FAIL; chưa đạt điều kiện nghiệm thu |
| Task queue | 3 failures | CLI claim vẫn có thể ném `UnicodeEncodeError` trên Windows `cp1252`, phá vỡ JSON contract; các lỗi concurrent là hệ quả trực tiếp |
| Tuning pipeline | 2 errors | `scripts/tuning_build_dataset.py` vẫn in Unicode qua stdout Windows và lỗi tại `build_specialized_flow()` |
| Parity audit manifest `run_20261213T010533Z_176710b5` | 155 BT, 54 DB, 1 matched clean, 207 `LOGIC_PARITY_ALERT` | H-04 được xác nhận ở mức nghiêm trọng hơn; chưa được promotion strategy/risk |

### 9.2. Trạng thái các finding sau vòng 2

| Finding | Trạng thái | Nhận định |
|---|---|---|
| H-01 | **Chưa resolve** | Lock timeout và JSON error path đã được bổ sung, nhưng output Unicode vẫn làm `claim` thất bại trên môi trường Windows thực tế |
| H-02 | **Chưa resolve** | Có resolver dùng chung ở một số entry point, nhưng default/JSON/SQLite/runtime vẫn chưa có một effective-config snapshot bắt buộc cho mọi đường chạy |
| H-03 | **Chưa resolve** | Live và parity vẫn còn các lifecycle implementation riêng; chưa có contract test so sánh event sequence Live/Paper/Backtest |
| H-04 | **Đã kiểm chứng, chưa xử lý** | Audit dữ liệu thật phát hiện 207 alert; cần phân loại nguyên nhân trước khi kết luận drift là lỗi logic hay sai phạm vi dữ liệu |
| M-02 | **Đã xử lý cục bộ** | `get_plan_profile()` đã dùng một snapshot loader thay vì gọi loader hai lần |
| M-01 | **Chưa resolve** | Default vẫn lặp ở model/constructor/initialize và còn dùng `value or default` |

### 9.3. Đề xuất tối ưu logic giao dịch và SMC

Các đề xuất dưới đây là backlog kiểm chứng, chưa phải quyết định thay đổi chiến lược.

1. **Chuẩn hóa causal event model:** mỗi tín hiệu phải mang `decision_time`, `last_closed_bar_time`, `trigger_time`, `entry_time`, `config_hash` và `data_cutoff`. Từ chối backtest nếu bất kỳ input nào có timestamp sau `decision_time`.
2. **Tách primitive SMC khỏi policy của từng flow:** dùng primitive chung cho closed-bar swing, sweep/wick probe, body acceptance, invalidation và retest; flow chỉ truyền policy. Điều này giảm bất đối xứng BUY/SELL và giúp contract test cùng một chuỗi nến cho hai phía.
3. **Đưa lifecycle về state transition thuần:** định nghĩa event chuẩn `ENTRY`, `BE_ARMED`, `PARTIAL_CLOSE`, `DEFENSIVE_LOCK`, `TRAIL_UPDATE`, `EXIT`; Live/Paper/Backtest chỉ làm adapter. So sánh event sequence, không chỉ R cuối cùng.
4. **Bổ sung invariants quản trị lệnh:** không được nới SL theo hướng tăng rủi ro, không được partial close vượt khối lượng còn lại, chỉ được arm BE sau khi đạt ngưỡng đã đóng/được tick xác nhận, và không được có hai exit terminal cho một position.
5. **Phân tích rejected expectancy trước mọi filter mới:** mỗi filter phải báo số lệnh bị loại, expectancy nhóm bị loại, marginal Net R/PF/MaxDD và kết quả Half-1/Half-2. Không áp dụng filter nếu chỉ cải thiện một đoạn mẫu ngắn.
6. **Mô hình hóa tick gap và execution cost riêng:** không gộp thiếu dữ liệu, spread/slippage và gate nghiệp vụ vào một nhóm “không có lệnh”. Mỗi nguyên nhân phải có mã loại trừ và được ghi vào manifest.

### 9.4. Đề xuất tối ưu code và kiến trúc

1. **SSOT cấu hình:** tạo một `EffectiveConfig` bất biến, resolve một lần ở boundary, ghi nguồn của từng field (`default/json/sqlite/runtime`), version và hash. Live, Paper và Backtest nhận cùng object này.
2. **Storage identity duy nhất:** chuẩn hóa `(symbol, flow_id, mode, db_path, origin)` thành một identity object; cấm caller tự ghép tên file SQLite.
3. **Xử lý lỗi fail-closed có phân loại:** phân biệt `NO_DATA`, `INVALID_DATA`, `CONFIG_DEGRADED`, `LOCK_TIMEOUT`, `EXECUTION_ERROR`; lỗi cấu hình chiến lược không được tự động rơi về default mà không có cảnh báo vận hành.
4. **Sửa encoding boundary:** cấu hình stdout/stderr UTF-8 cho CLI và subprocess; JSON machine-readable phải không phụ thuộc locale Windows. Bổ sung test với title/note tiếng Việt cho task queue và tuning pipeline.
5. **Giảm module khổng lồ theo boundary:** ưu tiên tách `config resolution`, `signal detection`, `risk sizing`, `lifecycle`, `persistence`, `orchestration`; giữ facade tương thích để giảm phạm vi migration.
6. **Kiểm soát thay đổi bằng manifest:** mỗi backtest phải lưu code revision, config hash, data inventory, timezone, cost model và source DB; audit phải từ chối so sánh nếu metadata không tương thích.

### 9.5. Đề xuất tối ưu nghiệp vụ vận hành

1. **Promotion gate bắt buộc:** không cho chuyển flow sang LIVE hoặc đổi tham số strategy/risk khi full suite fail, `LOGIC_PARITY_ALERT > 0`, thiếu config hash hoặc còn position mở không được reconcile.
2. **Runbook xử lý parity alert:** phân loại theo thứ tự `data scope → origin/storage → config snapshot → gate/cooldown → signal logic → lifecycle`; mỗi alert phải có owner, nguyên nhân gốc và trạng thái xử lý.
3. **Canary theo flow:** mọi thay đổi chỉ chạy PAPER/canary trên một flow và một symbol trước; theo dõi execution cost, lifecycle drift, rejected expectancy và drawdown trong cửa sổ cố định.
4. **Báo cáo vận hành định kỳ:** tách KPI chiến lược (`Net R`, `PF`, `Win%`, `MaxDD`) khỏi KPI chất lượng hệ thống (`data completeness`, `tick gap`, `parity alert`, `config drift`, `order reject`).
5. **Bảo toàn khả năng truy vết:** không xóa hoặc ghi đè manifest/DB lịch sử khi tuning; mọi thay đổi tham số phải có before/after, lý do, người thực hiện và kết quả backtest.

### 9.6. Thứ tự xử lý được đề xuất

1. Sửa UTF-8 boundary và chạy lại riêng toàn bộ `test_task_queue.py` cùng các test tuning bị lỗi.
2. Đóng băng resolver/storage identity và tạo effective-config manifest.
3. Re-run parity audit trên cùng một cửa sổ dữ liệu, cùng config hash và cùng origin scope; điều tra toàn bộ `LOGIC_PARITY_ALERT`.
4. Hợp nhất lifecycle event contract và thêm test Live/Paper/Backtest.
5. Chỉ sau khi các cổng trên đạt mới thực hiện A/B, walk-forward, plateau và rejected-expectancy cho bất kỳ thay đổi filter/SL/TP/risk nào.


## 10. Phụ lục vòng 3 — 2026-12-17: freeze resolver/storage, re-run parity, lifecycle contract

| Hạng mục | Thay đổi | Trạng thái |
|---|---|---|
| H-01 | `tools/task_queue.py`: stdout/stderr UTF-8; `_AtomicFileLock` coi `PermissionError` (Windows, file đang bị xóa) là tranh chấp lock | Đã xử lý, `test_task_queue.py` PASS |
| H-02 | `app/effective_config.py`: snapshot bất biến, nguồn từng field (`default/json/sqlite`), `config_hash`, `degraded_reasons`, `require_not_degraded()`; manifest backtest ghi `effective_config` | Đã xử lý cho backtest; live runtime chưa bắt buộc dùng snapshot |
| M-04 | `app/flow_storage_identity.py`: `FlowStorageIdentity`, resolver DB duy nhất, phát hiện collision; backtest ủy quyền cho resolver này, manifest ghi `storage_identities` | Đã xử lý cho backtest; `app/main.py`, `routine_state.py`, `trading_report.py` vẫn tự ghép đường dẫn |
| H-03 | `app/lifecycle_contract.py`: `decide_near_tp_action` (Extend/Partial/DefensiveLock) và `validate_event_sequence`; Live (`live_trading.py`) và Backtest cùng gọi; backtest trả `lifecycle_events` | Đã hợp nhất nhánh Near-TP; BE/Pre-News BE vẫn là hai implementation riêng |
| H-04 | Re-run audit 1 ngày: `CLEAN=3, COST=5, LIFECYCLE=3, LOGIC_ALERT=1` (B7 `DB_ONLY_UNEXPLAINED`) | Nguyên nhân gốc chưa xác định; 207 alert ở manifest cũ chưa phân loại |

Đối chứng trước/sau refactor: 11 lệnh, Net +7.90R, cùng chuỗi lifecycle từng lệnh và cùng config sha `4902f7ad` (manifest `run_20261216T233053Z` so với `run_20261216T233722Z`).

Test: `test_lifecycle_contract.py`, `test_effective_config.py` (mới, 42 test); full suite 373 test, chỉ 1 error race lock Windows, đã sửa và chạy lại `test_task_queue.py` PASS.


## 11. Sổ theo dõi trạng thái finding — cập nhật 2026-12-17

Ba nhóm: **Đã sửa**, **Sẽ sửa sau** (có kế hoạch), **Không sửa / chờ quyết định** (cần chủ sở hữu chốt; chưa có quyết định nào được ghi nhận từ người dùng nên không tự gán "không sửa").

### 11.1. Đã sửa

| ID | Nội dung đã sửa | File chính | Kiểm chứng |
|---|---|---|---|
| H-01 | Stdout/stderr UTF-8; lock coi `PermissionError` (Windows) là tranh chấp; timeout trả JSON lỗi | `tools/task_queue.py`, `scripts/tuning_build_dataset.py` | `test_task_queue.py`, `test_tuning_pipeline.py` PASS (24/24 và 47/47 cùng test mới) |
| M-02 | `get_plan_profile()` dùng một snapshot loader | `app/configs/plan_profiles.py` | Vòng 2 |
| H-02 (một phần) | Snapshot cấu hình bất biến + `config_hash` + nguồn từng field + cờ `degraded`; manifest backtest ghi `effective_config` | `app/effective_config.py`, `scripts/backtest_live_parity.py` | `test_effective_config.py` |
| M-04 (một phần) | Resolver đường dẫn DB duy nhất + phát hiện collision; backtest dùng chung; manifest ghi `storage_identities` | `app/flow_storage_identity.py` | `test_effective_config.py` |
| H-03 (một phần) | Quyết định Near-TP (nới TP, chốt 50%, khóa lãi phòng thủ) dùng chung Live ↔ Backtest; thêm `validate_event_sequence`, `is_sl_not_widened`, `lifecycle_events` | `app/lifecycle_contract.py`, `app/live_trading.py`, `scripts/backtest_live_parity.py` | `test_lifecycle_contract.py`; audit trước/sau giống hệt (11 lệnh, +7.90R, sha `4902f7ad`) |

### 11.2. Sẽ sửa sau (backlog tại thời điểm lập audit)

| ID | Việc còn lại | Ưu tiên | Ghi chú |
|---|---|---|---|
| H-04 | Điều tra nguyên nhân gốc B7 `DB_ONLY_UNEXPLAINED` (lệnh SELL 00:40 UTC có trong DB, thiếu trong backtest); phân loại 207 alert của manifest `run_20261213T010533Z_176710b5` | Cao | Nguyên nhân gốc **chưa xác định**; không dùng làm căn cứ sửa strategy |
| H-02 | Buộc `live_trading.py`, `experimental_flows.py` (manager), `paper_api.py` dùng snapshot; production fail-closed khi `degraded` | Cao | Hiện mới backtest ghi manifest |
| M-04 | Thay phần tự ghép đường dẫn DB ở `app/main.py`, `app/routine_state.py`, `app/trading_report.py` bằng `FlowStorageIdentity` | Trung bình | |
| H-03 | Hợp nhất Break-Even / Pre-News BE; contract test chạy cùng chuỗi tick cho Live, Paper, Backtest (hiện chỉ có test event cho backtest và test decision) | Trung bình | |
| M-01 | Gom default tham số về một schema; phân biệt `None` với `0` (bỏ `value or default`) | Trung bình | |
| M-03, M-06 | Phân loại lỗi (`NO_DATA`, `INVALID_DATA`, `CONFIG_DEGRADED`, `LOCK_TIMEOUT`), thay `except Exception`/`pass` ở boundary | Trung bình | Snapshot mới đã báo `degraded` nhưng loader cũ vẫn nuốt lỗi |
| M-05, M-07 | Tách module lớn; chuẩn hóa primitive SMC dùng chung và property test BUY↔SELL | Thấp–Trung bình | Cần backtest-first trước khi đụng logic strategy |
| L-01 | Cập nhật `docs/ARCHITECTURE.md`: bảng entrypoint → store → nguồn config, module mới | Thấp | |
| L-03 | Cài và cố định Ruff trong `requirements-dev.txt`, chạy trong CI | Thấp | |
| Mới | Bổ sung test task queue/tuning với tiêu đề tiếng Việt; chạy lại full suite sau sửa lock lần cuối (mới chạy lại 3 file test) | Trung bình | |

### 11.3. Không sửa / chờ quyết định

| ID | Vấn đề | Cần ai quyết định |
|---|---|---|
| L-02 | Code còn comment/docstring trái `AGENTS.md` mục 1: chọn nới quy ước hay migrate code. Không tự xóa comment ở vùng strategy/risk | Chủ dự án |
| Chiến lược | Chưa kết luận filter/threshold SMC nào sai hoặc có lợi: cần A/B, Walk-Forward, Plateau, Rejected Expectancy theo `AGENTS.md` mục 2 | Chủ dự án, sau khi H-04 sạch |
| Look-ahead | Chưa audit từng hàm `backtest_*_flow` | Chủ dự án |

Chưa có mục nào được người dùng xác nhận là "không sửa". Khi có quyết định, cập nhật mục 11.3 kèm lý do và người quyết định.

### 11.4. Rủi ro còn lại cần nhớ

- Phần "đã sửa một phần" chưa áp dụng cho runtime live; chỉ backtest ghi hash và identity.
- Test lock concurrent trên Windows từng flaky; đã sửa nhưng chỉ chạy lại một lần.
- Audit chạy lại chỉ cho cửa sổ 1 ngày, không thay thế audit 7 ngày.


## 12. Đánh giá lại finding: không phải lỗi hoặc hoãn — ghi chú cho cả nhóm

Mục này ghi các finding mà sau khi đọc lại code tôi thấy **không phải lỗi như mô tả ban đầu** hoặc **chưa cần sửa ngay**, kèm lý do. Đây là đánh giá của người review, chưa phải quyết định của chủ dự án; mục nào đánh dấu "cần xác nhận" thì chờ chủ dự án chốt.

### 12.1. Mô tả ban đầu quá mức hoặc không chính xác

| ID | Mô tả ban đầu | Thực tế sau khi đọc lại | Kết luận |
|---|---|---|---|
| M-03 | Loader config "nuốt lỗi, fail-open im lặng" | `_load_legacy_json_flow_overrides` và `read_db_flow_overrides_readonly` có `logger.error` kèm đường dẫn và nguyên nhân, và giữ bản **last-known-good** theo từng file/flow. Chỉ lần nạp đầu tiên thất bại mới trả `{}` (rơi về default) | Hạ mức: không im lặng. Phần còn thiếu là tín hiệu cho vận hành; đã có `degraded` ở snapshot mới, chưa nối vào live |
| H-02 | "Backtest có thể đọc snapshot khác live" | Live (`live_trading.py`, `paper_api.py`) và backtest cùng gọi `resolve_effective_flow_configs()` với thứ tự DB → JSON → default. Khác biệt thực tế chỉ có khi hai tiến trình trỏ tới DB khác nhau | Hạ mức: rủi ro là drift theo thời điểm/DB, không phải hai logic precedence khác nhau. Vẫn nên buộc dùng snapshot (backlog) |
| M-04 | "Nhiều nơi tự khai báo `db_path`" | `db_path` mỗi flow trong `DEFAULT_EXPERIMENTAL_FLOWS` là **chủ ý** (mỗi flow một DB cô lập). Vấn đề thật chỉ là các caller tự ghép tên file | Giữ thiết kế; chỉ gom caller về `FlowStorageIdentity` (backlog) |
| H-03 | "Hai implementation lớn của cùng lifecycle" | Các hàm quyết định (`check_break_even_trigger`, `check_momentum_tp_extension`, `check_defensive_profit_lock`, `compute_partial_close_volume`) vốn đã dùng chung từ `app/smc_risk.py`. Phần lặp là điều phối; nhánh Near-TP đã hợp nhất, còn BE/Pre-News BE | Đã giảm; phần còn lại là hoãn |

### 12.2. Chưa chứng minh được là lỗi (không sửa cho tới khi có dữ liệu)

| ID | Lý do |
|---|---|
| M-07 | Bất đối xứng BUY↔SELL/giữa các flow mới là **nghi ngờ**, chưa có ca cụ thể. Phần Near-TP đã có test đối xứng BUY↔SELL đạt. Các filter còn lại phải qua A/B và Walk-Forward theo `AGENTS.md` mục 2 trước khi đụng |
| M-01 | Rủi ro `value or default` làm giá trị `0` thành default chỉ có ý nghĩa nếu `0` là giá trị hợp lệ cho các tham số đó (`displacement_mult`, `min_wick_body_ratio`, `buffer_atr_mult`, `swing_left`). Chưa xác nhận trường hợp nào dùng `0`. Cần xác nhận trước khi sửa |
| M-06 | Chưa duyệt từng khối `except Exception`; nhiều khối là best-effort có chủ ý (notify, cache, sync). Chỉ sửa các khối ở đường quyết định giao dịch/dữ liệu |
| H-04 | Con số 207 alert thuộc manifest nhiều ngày, nhiều flow. Cửa sổ 1 ngày chạy lại chỉ còn 1 alert (B7). Chưa biết 207 là drift thật hay do phạm vi dữ liệu/DB cũ. Không kết luận trước khi phân loại |

### 12.3. Hoãn có chủ đích (không phải bug)

| ID | Lý do hoãn |
|---|---|
| M-05 | Module lớn là nợ kỹ thuật, không gây sai kết quả. Tách module rủi ro hồi quy cao; chỉ làm khi có thời gian test đầy đủ, không làm cùng lúc với sửa logic |
| L-01 | Tài liệu: cập nhật sau khi chốt phần backlog kiến trúc, tránh viết hai lần |
| L-03 | Ruff/lint là cải tiến quy trình, không ảnh hưởng vận hành |
| L-02 | Cần xác nhận: quy ước "không comment" trái với code hiện có. Đây là quyết định chính sách, không phải lỗi runtime |

### 12.4. Kết quả test từng được báo là lỗi

| Test | Trạng thái | Ghi chú |
|---|---|---|
| `test_task_queue` (3 failures vòng 2) | Đã sửa | Lỗi Unicode `cp1252` và race lock Windows (`PermissionError`) |
| `test_tuning_pipeline` (2 errors vòng 2) | Đã sửa | Lỗi in Unicode ra stdout |
| `test_lock_timeout_json_contract_dead_pid_recovery_and_stress_rounds` (error trong full suite) | Đã sửa | Chỉ chạy lại 1 lần sau sửa; cần theo dõi flaky |

Chưa có test nào được tôi đánh dấu "bỏ qua" hoặc "không phải lỗi".

## 13. Cập nhật xử lý ngày 2026-12-17

| Nhóm | Kết quả |
|---|---|
| H-01 | Đã xử lý mã hóa UTF-8 cho subprocess task queue và kiểm tra lock Windows; bổ sung test tiêu đề tiếng Việt. |
| H-02/M-04 | Đã nối snapshot cấu hình hiệu lực vào lifespan, Live/Paper; thêm fail-closed khi snapshot degraded; gom các caller báo cáo/routine về storage identity. |
| H-03 | Đã khóa contract không cho lặp `BE_ARMED`, lặp `PRE_NEWS_BE`, hoặc trộn hai trạng thái; sửa bảo toàn giá trị `0` ở tham số L2; lỗi TP barrier không còn bị nuốt. |
| H-04 | Đã sửa parity snapshot external liquidity theo đúng thời điểm break và phân loại BT ngoài cửa sổ DB thành data-scope gate. Audit B7 hiện vẫn còn một `DB_ONLY_UNEXPLAINED` và một `TRAIL_VS_BE`, chưa được phép coi là sạch. |
| M-01/M-03/M-06 | Đã sửa các call site `None` vs `0`, tuning fail-closed khi build dataset lỗi, và partial-volume fallback không còn tự đặt `0.01/0.01`; dữ liệu lỗi được ghi nhận. |
| L-01/L-03 | Đã cập nhật `docs/ARCHITECTURE.md` và thêm Ruff vào `requirements-dev.txt`. |
| Kiểm thử | Full suite: 381 tests, PASS; compileall PASS; diff check PASS. |

### 13.1. Tồn đọng sau xử lý

- B7 `TRAIL_VS_BE` cần một run parity có cùng snapshot lịch tin tức tại thời điểm vận hành; chưa thay đổi quy tắc chiến lược để che kết quả.
- Snapshot hiện được truyền vào các consumer chính, nhưng cơ chế hot-reload cấu hình của `ExperimentalFlowManager` vẫn là điểm cần thiết kế quyết định rõ: snapshot bất biến theo process hay cho phép reload theo version.
- M-05, M-07, L-02 và các thay đổi filter/threshold SMC tiếp tục bị giữ lại vì chưa có A/B, Walk-Forward, Plateau và Rejected Expectancy đạt yêu cầu.

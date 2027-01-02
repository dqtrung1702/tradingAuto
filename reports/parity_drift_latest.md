# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`PASS`)

- **Thời điểm kiểm toán (UTC):** `2027-01-01T21:20:11+00:00`
- **Manifest Run ID:** `run_20270101T212010Z_caa794db`
- **Config SHA-256:** `caa794db72a734748f7e25d187aac406ea31a726fd92ea4af10f0869f3593b33`
- **Manifest Path:** `C:\tradingAuto\scratch\parity_audits\run_20270101T212010Z_caa794db.json`
- **Cửa sổ đối chiếu (UTC):** `2026-12-31T21:00:00+00:00` -> `2027-01-01T21:20:10.179000+00:00`
- **Tổng lệnh Backtest / DB:** `1` BT | `1` DB | `1` cặp khớp

## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch

| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |
| :--- | :---: | :--- |
| `MATCHED_CLEAN` | **1** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |
| `EXECUTION_COST_DRIFT` | **0** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |
| `LIFECYCLE_DRIFT` | **0** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |
| `BT_ONLY_DATA_OR_GATE` | **0** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |
| `LOGIC_PARITY_ALERT` | **0** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY=0`, `DB_ONLY=0`) |

## 2. Ma trận theo từng Luồng

| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `B11` | `BTCUSDc` | 1 | 1 | 0 | 0 | 0 | **0** |

## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`

_0 cảnh báo lệch logic (`100% Parity Clean / Explained`)._

## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu

_Không phát sinh trượt giá, lệch vòng đời hay chặn cổng dữ liệu._

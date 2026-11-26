# ARCHITECTURE - KIẾN TRÚC KỸ THUẬT HỆ THỐNG (SYSTEM ARCHITECTURE)

> **Dự án:** RadarTrading - Hệ thống SMC 2 Luồng.  
> **Mục tiêu:** Cung cấp tài liệu thiết kế kiến trúc kỹ thuật toàn diện, sơ đồ luồng dữ liệu, cấu trúc module, cơ sở dữ liệu và cơ chế thực thi lệnh.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md)

---

## 1. TỔNG QUAN KIẾN TRÚC HỆ THỐNG (HIGH-LEVEL ARCHITECTURE)

Hệ thống được thiết kế theo kiến trúc hướng module (Modular Monolith), phân tầng chặt chẽ giữa tầng Dữ liệu, tầng Xử lý nghiệp vụ SMC, tầng Quản lý rủi ro & Khớp lệnh, và tầng Giao diện / Thông báo:

```mermaid
flowchart TD
    subgraph Data_Layer ["1. DATA INGESTION & PIPELINE"]
        MT5["MetaTrader 5 Terminal"] -->|"Tick Feed (Bid/Ask)"| Ingest["app/ingestion.py"]
        Ingest -->|"1s Min/Max Aggregation"| ParquetStore["data/parquet_ticks/ (Parquet)"]
        ParquetStore -->|"Resample Engine"| Resample["app/indicators.py (OHLCV Store)"]
    end

    subgraph Core_Engine ["2. SMC CORE STRATEGY & DUAL-MODEL ENGINE"]
        Resample --> StateMachine["app/smc_auto.py (SMC State Machine)"]
        Strategy["app/smc_strategy.py"] --> StateMachine
        
        StateMachine --> L1["Layer 1: Macro Structure Bias (1h/4h)"]
        L1 --> L2["Layer 2: Setup POI Detection (OB/FVG 9m/15m)"]
        L2 --> L3["Layer 3: Retest & Invalidation Tracker"]
        L3 --> L4{"Layer 4: Execution Engine"}
        
        L4 -->|"Model 1"| M1["POI Retest + MSS/SFP Trigger"]
        L4 -->|"Model 2"| M2["Standalone SFP Liquidity Sweep"]
    end

    subgraph Risk_Execution ["3. RISK & ORDER EXECUTION"]
        M1 & M2 --> RiskCheck{"Risk & Limits Check"}
        RiskCheck -->|"Limit 3 Trades / Global"| Sizer["Dynamic Sizing & SL/TP Clamping"]
        Sizer --> Execution["app/paper_trading.py (Tick-by-Tick Simulator)"]
        Execution --> DB[("data/paper_trading.sqlite3")]
    end

    subgraph UI_Notification ["4. UI & NOTIFICATIONS"]
        Execution --> Notifier["app/notifier.py (Telegram Dispatcher)"]
        Notifier --> Telegram["Telegram Channel / Group"]
        DB --> WebApp["app/main.py (FastHTML / Lightweight Charts)"]
    end
```

---

## 2. CÔNG NGHỆ SỬ DỤNG (TECH STACK)

| Thành phần | Công nghệ / Thư viện | Vai trò |
| :--- | :--- | :--- |
| **Ngôn ngữ lõi** | Python 3.10+ | Xử lý logic, tính toán định lượng và quản trị tiến trình |
| **Dữ liệu Tick** | MetaTrader5 API | Kết nối terminal MT5 nhận báo giá trực tiếp |
| **Xử lý dữ liệu lớn** | Pandas / Polars / PyArrow | Resample nến đa khung, lưu trữ và đọc Parquet tốc độ cao |
| **Lưu trữ trạng thái** | SQLite3 | Quản lý vị thế mở, lịch sử giao dịch và trạng thái runtime |
| **Giao diện Web** | FastHTML / FastAPI / Starlette | Cung cấp Web UI nhẹ, không cần frontend framework nặng |
| **Hiển thị biểu đồ** | TradingView Lightweight Charts | Vẽ biểu đồ nến, overlay vùng thanh khoản, FVG, OB theo thời gian thực |
| **Thông báo** | Async Telegram Bot API | Phát tín hiệu, cảnh báo mở lệnh, dời BE, chốt lệnh |

---

## 3. CƠ CHẾ BỘ LỌC 4 TẦNG & KIẾN TRÚC 2 LUỒNG (DUAL-MODEL PIPELINE)

Hệ thống sử dụng State Machine trong `app/smc_auto.py` để duyệt qua từng nến đóng của symbol:

```
┌────────────────────────────────────────────────────────────────────────┐
│                        QUY TRÌNH 4 TẦNG LỌC SMC                        │
├────────────────────────────────────────────────────────────────────────┤
│ TẦNG 1: MACRO BIAS (1h / 4h)                                           │
│  • Động cơ 4 trường hợp (HH/HL, LH/LL, Nén tam giác, Mở rộng loa kèn). │
│  • Bắt buộc phải có Bias xác định (BUY hoặc SELL).                      │
│                                                                        │
│ TẦNG 2: SETUP POI (9m / 15m)                                           │
│  • Tìm Order Block (OB) hoặc Fair Value Gap (FVG) cùng hướng Macro.    │
│                                                                        │
│ TẦNG 3: RETEST ZONE                                                    │
│  • Theo dõi giá hồi về chạm vào vùng POI. Vô hiệu nếu giá đâm thủng.   │
│                                                                        │
│ TẦNG 4: KÍCH HOẠT ENTRY (DUAL-MODEL EXECUTION)                         │
│  ├─ LUỒNG 1 (POI Retest):                                              │
│  │   • Đạt Tầng 3 (Retest) -> Nến Trigger xác nhận MSS hoặc SFP.       │
│  │   • Mở lệnh Luồng 1.                                                │
│  └─ LUỒNG 2 (Standalone SFP Liquidity Sweep):                          │
│      • Không có POI Tầng 2 & 3.                                        │
│      • Nến Trigger quét râu qua Đỉnh/Đáy của khung Setup hoặc Macro.   │
│      • Thân nến đóng nến xác nhận thuận xu hướng.                      │
│      • Mở lệnh Luồng 2.                                                │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 4. BỘ ĐIỀU PHỐI QUẢN TRỊ RỦI RO (RISK & SIZING ENGINE)

1. **Bộ tính toán khối lượng vị thế (Dynamic Sizing):**
   - Đọc số dư Equity hiện tại từ SQLite.
   - Xác định số tiền chấp nhận rủi ro: $\text{Risk} = \text{Equity} \times 1\%$.
   - Tự động chuẩn hóa Contract Size:
     * Với tài khoản Cent: Tự động nhân/chia tỷ giá quy đổi để số tiền hiển thị và trừ tiền luôn phản ánh USD chuẩn.
2. **Bộ giới hạn SL/TP (Clamping Engine):**
   - Áp dụng trần/sàn khoảng cách an toàn cho từng nhóm symbol:
     * `EURUSDc`: SL 6–25 pips, TP 9–35 pips.
     * `USDJPYc` / `EURJPYc`: SL 7–30 pips, TP 10–45 pips.
     * `XAUUSDc`: SL 1.8–5.0$, TP 2.4–8.0$.
     * `BTCUSDc`: SL 120–400$, TP 160–600$.
3. **Bộ quản lý số lệnh mở đồng thời (Concurrent Limit Manager):**
   - Tối đa **1 lệnh** cho mỗi mã giao dịch (ngăn chặn overtrading).
   - Tối đa **3 lệnh** đồng thời trên toàn danh mục (ngăn chặn rủi ro hệ thống).

---

## 5. THIẾT KẾ CƠ SỞ DỮ LIỆU (DATABASE SCHEMA)

Toàn bộ dữ liệu vị thế và trạng thái được lưu trong file SQLite `data/paper_trading.sqlite3`:

### 5.1 Bảng `open_positions` (Vị thế đang mở)
```sql
CREATE TABLE IF NOT EXISTS open_positions (
    position_id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('buy', 'sell')),
    volume REAL NOT NULL,
    entry_price REAL NOT NULL,
    stop_loss REAL NOT NULL,
    take_profit REAL NOT NULL,
    open_time TEXT NOT NULL,
    model TEXT DEFAULT 'model_1_poi',
    be_activated INTEGER DEFAULT 0,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_open_positions_symbol ON open_positions(symbol);
```

### 5.2 Bảng `closed_trades` (Lịch sử lệnh đã chốt)
```sql
CREATE TABLE IF NOT EXISTS closed_trades (
    trade_id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    volume REAL NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    stop_loss REAL NOT NULL,
    take_profit REAL NOT NULL,
    open_time TEXT NOT NULL,
    close_time TEXT NOT NULL,
    pnl_usd REAL NOT NULL,
    outcome TEXT CHECK(outcome IN ('WIN', 'LOSS', 'BE')),
    model TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_closed_trades_symbol ON closed_trades(symbol);
```

### 5.3 Bảng `paper_symbol_auto_state` (Trạng thái Runtime)
```sql
CREATE TABLE IF NOT EXISTS paper_symbol_auto_state (
    symbol TEXT PRIMARY KEY,
    is_auto_enabled INTEGER DEFAULT 0,
    timeframe_preset TEXT DEFAULT '3m_9m_1h',
    trigger_tf TEXT DEFAULT '3min',
    setup_tf TEXT DEFAULT '9min',
    macro_tf TEXT DEFAULT '1h',
    macro_bias TEXT,
    stage TEXT DEFAULT 'zone',
    setup_json TEXT,
    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
);
```

---

## 6. HỆ THỐNG CẢNH BÁO TỨC THỜI (TELEGRAM DISPATCHER)

Module `app/notifier.py` đảm nhiệm phát tin bất đồng bộ:
- **Alert Mở lệnh:** Báo chi tiết Symbol, Chiều lệnh, Luồng (Model 1 / Model 2), Entry, SL, TP, Khối lượng Lot.
- **Alert Dời BE:** Thông báo ngay khi giá chạm +1.0R và SL đã dời về hòa vốn (Risk-Free).
- **Alert Chốt lệnh:** Báo kết quả chốt lời WIN (+$$$) hoặc chạm BE ($0) hoặc chạm SL (-$$$).
- **Alert Ngắt mạch:** Báo động khi chạm Session Loss Limit (2%) hoặc Circuit Breaker (thua 2 lệnh liên tiếp).

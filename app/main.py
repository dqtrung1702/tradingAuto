from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import logging
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, Response
from fastapi.encoders import jsonable_encoder

from .analyzer import snapshot_from_store, liquidity_pools
from .config import get_settings
from .market_data import MT5MarketDataService
from .notifier import periodic_notify
from .paper_api import PaperTradingService, router as paper_router
from .paper_store import PaperStore
from .smc_auto import SMCAutoEngine

logger = logging.getLogger(__name__)


def _process_market_tick(
    paper_service: PaperTradingService,
    auto_engine: SMCAutoEngine,
    quote: Any,
) -> None:
    paper_service.process_tick(quote)
    try:
        auto_engine.process_tick(quote)
    except Exception as exc:
        auto_engine._entry_block_reason = f"Auto engine error: {exc}"
        logger.exception("SMC auto tick processing failed: %s", exc)


def _setup_logging() -> None:
    log_file = "logs/app.log"
    try:
        import os

        os.makedirs(os.path.dirname(log_file), exist_ok=True)
    except Exception:
        pass

    root = logging.getLogger()
    root.setLevel(logging.INFO)

    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    has_file = any(
        isinstance(h, logging.FileHandler) and "app.log" in getattr(h, "baseFilename", "")
        for h in root.handlers
    )
    if not has_file:
        try:
            fh = logging.FileHandler(log_file, encoding="utf-8")
            fh.setLevel(logging.INFO)
            fh.setFormatter(formatter)
            root.addHandler(fh)
        except Exception:
            pass

    has_stream = any(isinstance(h, logging.StreamHandler) for h in root.handlers)
    if not has_stream:
        sh = logging.StreamHandler()
        sh.setLevel(logging.INFO)
        sh.setFormatter(formatter)
        root.addHandler(sh)
    else:
        for h in root.handlers:
            h.setLevel(logging.INFO)


_setup_logging()

FAVICON_SVG = """<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'>
  <defs>
    <linearGradient id='g' x1='0%' y1='0%' x2='100%' y2='100%'>
      <stop offset='0%' stop-color='#121b2e'/>
      <stop offset='100%' stop-color='#2bd9a7'/>
    </linearGradient>
  </defs>
  <rect width='64' height='64' rx='12' fill='url(#g)'/>
  <path d='M18 42 L18 22 L28 22 L32 30 L36 22 L46 22 L46 42 L38 42 L38 30 L32 40 L26 30 L26 42 Z'
        fill='#e8ecf7'/>
</svg>"""

@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    store = PaperStore(Path(settings.paper_db_path))
    store.initialize()
    market_data = MT5MarketDataService(settings)
    paper_service = PaperTradingService(store, market_data)
    application.state.paper_store = store
    application.state.market_data = market_data
    application.state.paper_service = paper_service

    runtime_task: asyncio.Task[None] | None = None
    notifier_task: asyncio.Task[None] | None = None
    try:
        await market_data.start()
        await paper_service.recover()
        if hasattr(paper_service, "selected_symbol") and paper_service.selected_symbol:
            settings.symbol = paper_service.selected_symbol
        auto_engine = SMCAutoEngine(store, market_data, settings, paper_service)
        auto_engine.initialize()
        auto_engine.schedule_history_warmup(paper_service.selected_symbol)
        application.state.smc_auto_engine = auto_engine

        def process_tick(quote: Any) -> None:
            _process_market_tick(paper_service, auto_engine, quote)

        runtime_task = asyncio.create_task(
            market_data.run(process_tick),
            name="paper-market-data",
        )

        def report_runtime_failure(task: asyncio.Task[None]) -> None:
            if task.cancelled():
                return
            error = task.exception()
            if error is not None:
                logger.error(
                    "Paper market-data task stopped unexpectedly: %s",
                    error,
                    exc_info=(type(error), error, error.__traceback__),
                )
                paper_service.mark_runtime_error(str(error))

        runtime_task.add_done_callback(report_runtime_failure)
        # Thông báo Telegram chuyển sang mô hình event-driven (tức thời khi pass L3->L4),
        # không cần vòng lặp periodic_notify polling 5s nữa.
        try:
            yield
        except asyncio.CancelledError:
            logger.info("Lifespan nhận tín hiệu dừng (reload/shutdown).")
    except Exception:
        logger.exception("FastAPI startup or runtime failed.")
        raise
    finally:
        tasks = [task for task in (runtime_task, notifier_task) if task is not None]
        auto_engine = getattr(application.state, "smc_auto_engine", None)
        if auto_engine is not None:
            tasks.extend(auto_engine._history_tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await market_data.stop()


app = FastAPI(title="RadarTrading", version="1.0.0", lifespan=lifespan)
app.include_router(paper_router)


def _selected_symbol() -> str:
    service = getattr(app.state, "paper_service", None)
    if not isinstance(service, PaperTradingService) or not service.selected_symbol.strip():
        raise HTTPException(
            status_code=503,
            detail="Paper trading chưa xác định được symbol đang chọn.",
        )
    return service.selected_symbol


def _to_dict(obj: Any) -> Any:
    try:
        return obj.model_dump()  # type: ignore[attr-defined]
    except Exception:
        return jsonable_encoder(obj)


@app.get("/api/snapshot")
async def api_snapshot() -> Any:
    settings = get_settings()
    symbol = _selected_symbol()
    import time

    t0 = time.perf_counter()
    try:
        snap = await asyncio.to_thread(snapshot_from_store, settings, symbol=symbol)
    except Exception as exc:  # pragma: no cover - runtime guard
        logger.exception("Snapshot error: %s", exc)
        raise HTTPException(status_code=500, detail="Lỗi xử lý snapshot, xem log server.")
    if snap is None:
        raise HTTPException(
            status_code=404,
            detail=f"Không có dữ liệu tick cho symbol {symbol}.",
        )
    elapsed = time.perf_counter() - t0
    logger.info("api_snapshot success | elapsed=%.3fs", elapsed)
    return _to_dict(snap)


@app.get("/favicon.ico")
async def favicon() -> Response:
    return Response(content=FAVICON_SVG, media_type="image/svg+xml")


@app.get("/api/liquidity-pools")
async def api_liquidity_pools(tf: str = "45min") -> Any:
    settings = get_settings()
    symbol = _selected_symbol()
    try:
        res = await asyncio.to_thread(liquidity_pools, settings, symbol=symbol, timeframe=tf)
    except Exception as exc:  # pragma: no cover
        logger.exception("Pools error: %s", exc)
        raise HTTPException(status_code=500, detail="Lỗi xử lý liquidity pools.")
    return _to_dict(res)


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(content=HTML_PAGE)


HTML_PAGE = r"""<!doctype html>
<html lang="vi">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>RadarTrading</title>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;600;700&display=swap" rel="stylesheet">
  <script src="https://unpkg.com/lightweight-charts@4.1.0/dist/lightweight-charts.standalone.production.js"></script>
  <style>
    :root {
      --bg: #050a18;
      --panel: #0c1429;
      --muted: #8292b4;
      --text: #e8ecf7;
      --accent: #7ce7ac;
      --accent-2: #ffb86c;
      --danger: #ff7e67;
      --border: #1d2742;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; padding: 18px;
      background: radial-gradient(circle at 20% 20%, rgba(124,231,172,0.06), transparent 35%),
                  radial-gradient(circle at 80% 10%, rgba(255,184,108,0.08), transparent 28%),
                  var(--bg);
      font-family: 'Space Grotesk', 'DM Sans', system-ui;
      color: var(--text);
      min-height: 100vh;
    }
    header {
      display: flex; align-items: center; justify-content: space-between;
      margin-bottom: 14px;
    }
    .title { font-size: 20px; letter-spacing: 0.6px; font-weight: 700; }
    .pill {
      padding: 6px 10px; border-radius: 999px; font-size: 12px; font-weight: 600;
      border: 1px solid var(--border); background: rgba(255,255,255,0.04); color: var(--text);
    }
    .grid {
      display: flex;
      flex-direction: column;
      gap: 16px;
      align-items: stretch;
      width: 100%;
    }
    .card {
      background: linear-gradient(145deg, rgba(255,255,255,0.02), rgba(255,255,255,0.01));
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 14px;
      box-shadow: 0 15px 45px rgba(0,0,0,0.35);
      height: auto;
      align-self: start;
      width: 100%;
    }
    .card.chart { grid-area: chart; }
    .card.zones { grid-area: side; }
    .card.notes { grid-area: notes; }
    .card.hint { grid-area: hint; }
    .card.plan { grid-area: plan; }
    .card.poolchart { grid-area: poolchart; }
    .toolbar { display:flex; align-items:center; gap:10px; margin-bottom:8px; flex-wrap:wrap; }
    .tf-switch button {
      background: rgba(255,255,255,0.04);
      color: var(--text);
      border: 1px solid var(--border);
      padding: 6px 10px;
      border-radius: 10px;
      cursor: pointer;
      font-weight: 600;
    }
    .tf-switch button.active {
      background: linear-gradient(120deg, rgba(124,231,172,0.2), rgba(124,231,172,0.05));
      border-color: rgba(124,231,172,0.6);
      color: #dffff1;
    }
    #chart { height: 1280px; }
    .section-title { margin: 4px 0 10px 0; font-size: 14px; color: var(--muted); letter-spacing: 0.5px; }
    ol, ul { margin: 0; padding-left: 16px; }
    li { margin-bottom: 6px; color: var(--text); }
    .zone-buy { color: var(--accent); }
    .zone-sell { color: var(--danger); }
    .badge-row { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
    .stat { display:flex; align-items:center; gap:6px; font-size:12px; color: var(--muted); }
    .stat strong { color: var(--text); }
    .list-panel { max-height: 220px; overflow-y: auto; padding-right:6px; }
    #fibList { display:flex; flex-direction:column; gap:10px; margin-top:6px; }
    #fibList li, #weeklyFibList li { padding:8px 10px; border-radius:10px; background: rgba(255,255,255,0.03); border:1px solid rgba(255,255,255,0.04); }
    .alert {
      background: rgba(255,184,108,0.08);
      border: 1px solid rgba(255,184,108,0.5);
      color: #ffd9a0;
      padding: 10px 12px;
      border-radius: 10px;
      font-weight: 600;
      margin-top: 8px;
    }
    .table {
      width: 100%;
      border-collapse: collapse;
      color: var(--text);
      font-size: 12px;
    }
    .table th, .table td {
      padding: 6px 8px;
      border-bottom: 1px solid rgba(255,255,255,0.05);
      text-align: left;
      white-space: nowrap;
    }
    .muted { color: var(--muted); }
    .paper-card { margin-bottom:16px; }
    .paper-toolbar { display:flex; align-items:center; gap:8px; flex-wrap:wrap; }
    .paper-form { display:grid; grid-template-columns:repeat(auto-fit, minmax(150px, 1fr)); gap:10px; }
    .paper-field { display:flex; flex-direction:column; gap:5px; color:var(--muted); font-size:12px; }
    .paper-field input, .paper-field select {
      width:100%; padding:8px; border-radius:8px; border:1px solid var(--border);
      background:var(--panel); color:var(--text);
    }
    .paper-actions { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
    .paper-auto { margin:10px 0 14px; padding:10px; border:1px solid var(--border); border-radius:10px; }
    .paper-button {
      padding:8px 12px; border-radius:8px; border:1px solid var(--border);
      background:rgba(255,255,255,0.06); color:var(--text); font-weight:700; cursor:pointer;
    }
    .paper-button.primary { background:rgba(124,231,172,0.2); border-color:rgba(124,231,172,0.6); }
    .paper-button.danger { color:var(--danger); }
    .paper-button:disabled { opacity:0.45; cursor:not-allowed; }
    .paper-stats { display:flex; gap:12px; flex-wrap:wrap; margin:10px 0; }
    .paper-error { color:var(--danger); white-space:pre-wrap; margin:8px 0; }
    .paper-table-wrap { overflow-x:auto; }
    .paper-table { width:100%; border-collapse:collapse; font-size:12px; }
    .paper-table th, .paper-table td { padding:7px; border-bottom:1px solid rgba(255,255,255,0.06); text-align:left; white-space:nowrap; }
    .screen-nav {
      display: flex;
      align-items: center;
      gap: 10px;
      margin-bottom: 16px;
      padding: 6px;
      border-radius: 12px;
      border: 1px solid var(--border);
      background: rgba(12, 20, 41, 0.75);
      flex-wrap: wrap;
    }
    .screen-tab {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 9px 14px;
      border-radius: 9px;
      border: 1px solid transparent;
      background: transparent;
      color: var(--muted);
      font-family: inherit;
      font-size: 13px;
      font-weight: 600;
      cursor: pointer;
      transition: all 0.15s ease;
    }
    .screen-tab:hover {
      color: var(--text);
      background: rgba(255, 255, 255, 0.04);
    }
    .screen-tab.active {
      color: #dffff1;
      background: linear-gradient(120deg, rgba(124,231,172,0.22), rgba(124,231,172,0.06));
      border-color: rgba(124,231,172,0.55);
      box-shadow: 0 4px 14px rgba(0, 0, 0, 0.25);
    }
    .screen-tab-badge {
      font-size: 10px;
      padding: 2px 6px;
      border-radius: 999px;
      background: rgba(124,231,172,0.16);
      color: var(--accent);
      font-weight: 700;
    }
    .screen-panel {
      display: none;
      width: 100%;
    }
    .screen-panel.active {
      display: block;
    }
    @media (max-width: 1100px) {
      #chart { height: 400px; }
    }
    @media (max-width: 650px) {
      body { padding:10px; }
      .paper-table { font-size:11px; }
    }
  </style>
</head>
<body>
  <header>
    <div class="title">RadarTrading • Auto Trading / Vùng giá / Thanh khoản</div>
    <div class="badge-row">
      <span class="pill" id="biasBadge">Xu hướng ưu tiên: -</span>
      <span class="pill" id="trendBadge">H4/H1: -</span>
      <span class="pill" id="priceBadge">Giá hiện tại: -</span>
    </div>
  </header>

  <nav class="screen-nav" id="screenNav" aria-label="Chuyển màn hình chức năng">
    <button type="button" class="screen-tab active" id="tab-trading" data-screen="trading">
      <span>⚡ Auto &amp; Paper Trading</span>
      <span class="screen-tab-badge">Mặc định • Nhẹ</span>
    </button>
    <button type="button" class="screen-tab" id="tab-analysis" data-screen="analysis">
      <span>📈 Biểu đồ &amp; Phân tích (SMC / Fibo / Plan)</span>
    </button>
    <button type="button" class="screen-tab" id="tab-pools" data-screen="pools">
      <span>🌊 Pool Thanh khoản &amp; Dòng tiền</span>
    </button>
  </nav>

  <div class="screen-panel active" id="screen-trading" data-screen="trading">
  <section class="card paper-card" aria-labelledby="paperTitle">
    <div class="paper-toolbar">
      <div class="section-title" id="paperTitle" style="margin-right:auto;">Paper Trading · MT5 chỉ cung cấp giá; lệnh được mô phỏng cục bộ</div>
      <span class="pill" id="paperConnection">MT5: đang kiểm tra</span>
      <span class="pill" id="paperQuoteAge">Báo giá: -</span>
    </div>
    <div class="muted" id="paperStatusMessage" aria-live="polite"></div>
    <div class="paper-error" id="paperError" role="alert"></div>
    <div class="paper-auto">
      <div class="paper-actions">
        <div class="section-title" style="margin-right:auto;">SMC auto paper</div>
        <label class="paper-field" title="Khung nến vào lệnh (MSS &amp; Displacement)">Trigger
          <select id="autoTriggerTf" aria-label="Trigger timeframe">
            <option value="1min">1m</option>
            <option value="2min">2m</option>
            <option value="3min" selected>3m</option>
            <option value="4min">4m</option>
            <option value="5min">5m</option>
            <option value="6min">6m</option>
            <option value="9min">9m</option>
            <option value="10min">10m</option>
            <option value="12min">12m</option>
            <option value="15min">15m</option>
            <option value="20min">20m</option>
            <option value="30min">30m</option>
            <option value="45min">45m</option>
            <option value="1h">1h</option>
            <option value="2h">2h</option>
            <option value="3h">3h</option>
            <option value="4h">4h</option>
            <option value="6h">6h</option>
            <option value="8h">8h</option>
            <option value="12h">12h</option>
            <option value="1d">1d</option>
            <option value="1w">1w</option>
            <option value="1M">1M</option>
          </select>
        </label>
        <label class="paper-field" title="Khung nến tìm vùng OB/FVG">Setup
          <select id="autoSetupTf" aria-label="Setup timeframe">
            <option value="1min">1m</option>
            <option value="2min">2m</option>
            <option value="3min">3m</option>
            <option value="4min">4m</option>
            <option value="5min">5m</option>
            <option value="6min">6m</option>
            <option value="9min" selected>9m</option>
            <option value="10min">10m</option>
            <option value="12min">12m</option>
            <option value="15min">15m</option>
            <option value="20min">20m</option>
            <option value="30min">30m</option>
            <option value="45min">45m</option>
            <option value="1h">1h</option>
            <option value="2h">2h</option>
            <option value="3h">3h</option>
            <option value="4h">4h</option>
            <option value="6h">6h</option>
            <option value="8h">8h</option>
            <option value="12h">12h</option>
            <option value="1d">1d</option>
            <option value="1w">1w</option>
            <option value="1M">1M</option>
          </select>
        </label>
        <label class="paper-field" title="Khung nến lọc xu hướng lớn">Macro
          <select id="autoMacroTf" aria-label="Macro timeframe">
            <option value="1min">1m</option>
            <option value="2min">2m</option>
            <option value="3min">3m</option>
            <option value="4min">4m</option>
            <option value="5min">5m</option>
            <option value="6min">6m</option>
            <option value="9min">9m</option>
            <option value="10min">10m</option>
            <option value="12min">12m</option>
            <option value="15min">15m</option>
            <option value="20min">20m</option>
            <option value="30min">30m</option>
            <option value="45min">45m</option>
            <option value="1h" selected>1h</option>
            <option value="2h">2h</option>
            <option value="3h">3h</option>
            <option value="4h">4h</option>
            <option value="6h">6h</option>
            <option value="8h">8h</option>
            <option value="12h">12h</option>
            <option value="1d">1d</option>
            <option value="1w">1w</option>
            <option value="1M">1M</option>
          </select>
        </label>
        <label class="paper-field" title="Hệ số nhân ATR nến xung lực Displacement (mặc định 0.5)">Displacement
          <input type="number" id="autoDisplacementMult" min="0.1" max="3.0" step="0.05" value="0.5" style="width:75px;" />
        </label>
        <button class="paper-button" id="applyCustomTfBtn" type="button" style="align-self:flex-end;">Áp dụng</button>
        <button class="paper-button primary" id="autoEnable" type="button" disabled style="align-self:flex-end;">Enable auto</button>
        <button class="paper-button" id="autoPause" type="button" disabled style="align-self:flex-end;">Pause auto</button>
      </div>
      <div class="paper-stats" id="autoStatus" role="status" aria-live="polite">
        <span class="stat"><strong>Mode:</strong> <span id="auto-mode">-</span></span>
        <span class="stat"><strong>Timeframes:</strong> <span id="auto-timeframe_preset">-</span></span>
        <span class="stat"><strong>Symbol:</strong> <span id="auto-symbol">-</span></span>
        <span class="stat"><strong>Xu hướng chính (Macro):</strong> <span id="auto-bias">-</span></span>
        <span class="stat"><strong>Setup bias:</strong> <span id="auto-local_bias">-</span></span>
        <span class="stat"><strong>Displacement mult:</strong> <span id="auto-displacement_mult">0.5</span></span>
        <span class="stat"><strong>ATR(14) [Trigger]:</strong> <span id="auto-trigger_atr">-</span></span>
        <span class="stat"><strong>Ngưỡng nến Displacement:</strong> <span id="auto-displacement_threshold">-</span></span>
        <span class="stat"><strong>ATR(14) [Setup]:</strong> <span id="auto-setup_atr">-</span></span>
        <span class="stat"><strong>Setup stage:</strong> <span id="auto-setup_stage">-</span></span>
        <span class="stat"><strong>Day P&amp;L:</strong> <span id="auto-day_pnl">-</span></span>
        <span class="stat"><strong>Daily loss limit:</strong> <span id="auto-daily_loss_limit">-</span></span>
        <span class="stat"><strong>Entry-block reason:</strong> <span id="auto-entry_block_reason">-</span></span>
        <span class="stat"><strong>History:</strong> <span id="auto-history_state">-</span></span>
        <span class="stat"><strong>Backfill attempt:</strong> <span id="auto-history_attempt">-</span></span>
        <span class="stat"><strong>History progress:</strong> <span id="auto-history_progress">-</span></span>
        <span class="stat"><strong>History error:</strong> <span id="auto-history_error">-</span></span>
        <span class="stat"><strong>Cycle status:</strong> <span id="auto-cycle_status">-</span></span>
        <span class="stat"><strong>Cycle legs:</strong> <span id="auto-cycle_fill_count">-</span></span>
        <span class="stat"><strong>Cycle SL:</strong> <span id="auto-cycle_stop_loss">-</span></span>
        <span class="stat"><strong>Cycle TP:</strong> <span id="auto-cycle_take_profit">-</span></span>
        <span class="stat"><strong>Risk to stop:</strong> <span id="auto-cycle_planned_loss_to_stop">-</span></span>
        <span class="stat"><strong>Cycle realized P&amp;L:</strong> <span id="auto-cycle_actual_realized_pnl">-</span></span>
        <span class="stat"><strong>Last decision:</strong> <span id="auto-latest_gate">-</span></span>
        <span class="stat"><strong>Fills/hour:</strong> <span id="auto-fills_per_hour">-</span></span>
        <span class="stat"><strong>Cycles/hour:</strong> <span id="auto-cycles_per_hour">-</span></span>
        <span class="stat"><strong>Decision funnel:</strong> <span id="auto-funnel_counts">-</span></span>
        <span class="stat"><strong>History / data quality diagnostics:</strong> <span id="auto-diagnostics">-</span></span>
        <span class="stat"><strong>Cycle snapshot:</strong> <span id="auto-cycle_snapshot">-</span></span>
      </div>
      <div class="paper-error" id="autoStatusError" role="alert"></div>
      <div class="paper-error" id="autoError" role="alert"></div>
    </div>
    <div class="paper-form">
      <label class="paper-field">Symbol
        <select id="paperSymbol" aria-label="Symbol giao dịch"></select>
      </label>
      <label class="paper-field">Chiều lệnh
        <select id="paperSide">
          <option value="buy">Mua (Buy)</option>
          <option value="sell">Bán (Sell)</option>
        </select>
      </label>
      <label class="paper-field">Khối lượng (lot)
        <input id="paperVolume" type="number" min="0.01" step="0.01" value="0.01">
      </label>
      <label class="paper-field">Stop Loss
        <input id="paperStopLoss" type="number" min="0" step="any" placeholder="Tự động ±10 giá">
      </label>
      <label class="paper-field">Take Profit
        <input id="paperTakeProfit" type="number" min="0" step="any" placeholder="Tự động ±10 giá">
      </label>
    </div>
    <div class="paper-actions" style="margin-top:10px;">
      <button class="paper-button" id="paperPreview" type="button">Kiểm tra lệnh</button>
      <button class="paper-button primary" id="paperOpen" type="button" disabled>Xác nhận mở paper trade</button>
      <span class="muted" id="paperPreviewResult" aria-live="polite"></span>
    </div>
    <div class="paper-stats" id="paperAccount"></div>
    <div class="section-title">Vị thế paper đang mở</div>
    <div class="paper-table-wrap">
      <table class="paper-table">
        <thead><tr><th>Symbol</th><th>Chiều</th><th>Lot</th><th>Giá vào</th><th>SL</th><th>TP</th><th>P&amp;L chưa chốt</th><th></th></tr></thead>
        <tbody id="paperPositions"></tbody>
      </table>
    </div>
    <div class="section-title" style="margin-top:12px;">Lịch sử giao dịch</div>
    <div class="paper-table-wrap">
      <table class="paper-table">
        <thead><tr><th>Symbol</th><th>Chiều</th><th>Lot</th><th>Giá vào</th><th>Giá thoát</th><th>Lý do</th><th>P&amp;L đã chốt</th></tr></thead>
        <tbody id="paperHistory"></tbody>
      </table>
    </div>
  </section>
  </div>

  <div class="screen-panel" id="screen-analysis" data-screen="analysis">
  <div class="grid">
    <div class="card chart" style="position:relative;">
      <div class="toolbar">
        <div style="font-weight:700; color: var(--muted);">Khung thời gian</div>
        <div class="tf-switch" id="tfSwitch"></div>
        <div style="display:flex; align-items:center; gap:6px; margin-left:auto; flex-wrap:wrap;">
          <label for="candleLimit" style="color: var(--muted); font-size:12px;">Số nến hiển thị:</label>
          <input id="candleLimit" type="number" min="10" max="1000000" value="100" placeholder="Tất cả" style="width:90px; padding:4px 6px; border-radius:8px; border:1px solid var(--border); background:rgba(255,255,255,0.04); color:var(--text);" />
          <button id="applyLimit" type="button" style="padding:5px 10px; border-radius:8px; border:1px solid var(--border); background:rgba(124,231,172,0.18); color:var(--text); font-weight:600; cursor:pointer;">Áp dụng</button>
          <button id="refreshSnapshotBtn" type="button" class="paper-button" style="padding:5px 10px;">Làm mới phân tích</button>
        </div>
      </div>
      <div id="chart"></div>
      <div id="errorBox" style="margin-top:10px; color:#ff7e67; font-weight:600; display:none;"></div>
    </div>
    <div class="card zones">
      <div class="section-title" style="margin-bottom:6px;">Vùng giá (từ thấp lên cao)</div>
      <div class="list-panel" style="margin-bottom:8px;">
        <ol id="zoneList"></ol>
      </div>
      <div class="section-title" style="margin-top:4px; margin-bottom:6px;">Mức Fibonacci</div>
      <div style="margin-bottom:8px; padding-right:0;">
        <ul id="fibList" style="list-style:none; padding-left:0;"></ul>
      </div>
      <div class="section-title" style="margin-top:4px; margin-bottom:6px;">Mức Fibonacci tuần</div>
      <div style="margin-bottom:8px; padding-right:0;">
        <ul id="weeklyFibList" style="list-style:none; padding-left:0;"></ul>
      </div>
      <div class="section-title" style="margin-top:4px; margin-bottom:6px;">Ngưỡng cứng gần giá</div>
      <div style="margin-bottom:8px; padding-right:0;">
        <ul id="strongLevelList" style="list-style:none; padding-left:0;"></ul>
      </div>
      <div id="sweepNote" class="alert" style="display:none; margin-top:4px;"></div>
    </div>
    <div class="card notes">
      <div class="section-title">Ghi chú &amp; phân kỳ</div>
      <div style="padding-right:0;">
        <ul id="annoList" style="list-style:none; padding-left:0;"></ul>
      </div>
    </div>
    <div class="card hint">
      <div class="section-title">Gợi ý quan sát phản ứng giá tại vùng</div>
      <div style="padding-right:0;">
        <ul style="list-style:none; padding-left:0; color: var(--text); line-height:1.5;" id="reactionList"></ul>
      </div>
    </div>
    <div class="card plan">
      <div class="section-title">Alert theo zone map tuần</div>
      <div style="padding-right:0;">
        <ul id="planAlertList" style="list-style:none; padding-left:0;"></ul>
        <div class="section-title" style="margin-top:8px;">Key map tuần</div>
        <ul id="planKeyList" style="list-style:none; padding-left:0;"></ul>
      </div>
    </div>
  </div>
  </div>

  <div class="screen-panel" id="screen-pools" data-screen="pools">
  <div class="grid">
    <div class="card" id="poolDashboardCard">
      <div class="toolbar" style="justify-content:space-between; margin-bottom:8px;">
        <div class="section-title" style="margin:0;">Dashboard Pool thanh khoản &amp; dòng tiền</div>
        <button id="refreshPoolsBtn" type="button" class="paper-button" style="padding:5px 10px;">Làm mới Pool</button>
      </div>
      <div class="toolbar" id="poolTfSwitch" style="margin-bottom:8px;"></div>
      <div class="muted" id="poolState" style="margin-bottom:8px;"></div>
      <div id="poolTableWrap" style="overflow-x:auto;">
        <table class="table">
          <thead>
            <tr>
              <th>Loại</th><th>Range</th><th>Bias</th><th>Khoảng cách</th><th>Độ lệch ATR</th><th>Chạm vùng</th><th>Trạng thái</th>
            </tr>
          </thead>
          <tbody id="poolBody"></tbody>
        </table>
      </div>
      <div class="muted" id="poolError" style="color:#ff7e67; margin-top:6px;"></div>
    </div>

    <div class="card poolchart">
      <div class="section-title" style="margin-bottom:8px;">Biểu đồ Pool Thanh khoản &amp; Trendline</div>
      <div class="toolbar" style="margin-bottom:8px; justify-content:space-between; flex-wrap:wrap; gap:8px;">
        <div id="poolChartTfSwitch" style="display:flex; gap:8px; flex-wrap:wrap;"></div>
        <div style="display:flex; align-items:center; gap:6px; flex-wrap:wrap;">
          <label for="poolCandleLimit" style="color: var(--muted); font-size:12px;">Số nến hiển thị:</label>
          <input id="poolCandleLimit" type="number" min="10" max="1000000" value="100" placeholder="Tất cả" style="width:90px; padding:4px 6px; border-radius:8px; border:1px solid var(--border); background:rgba(255,255,255,0.04); color:var(--text);" />
          <button id="applyPoolLimit" type="button" style="padding:5px 10px; border-radius:8px; border:1px solid var(--border); background:rgba(124,231,172,0.18); color:var(--text); font-weight:600; cursor:pointer;">Áp dụng</button>
        </div>
      </div>
      <div id="poolChart" style="height:760px;"></div>
      <div id="poolTrendLegend" class="muted" style="margin-top:8px; font-size:12px; display:flex; gap:10px; flex-wrap:wrap;"></div>
    </div>
  </div>
  </div>

  <script>
    const palette = { buy:'#7ce7ac', sell:'#ff7e67', neutral:'#4da3ff' };
    let chart, candleSeries;
    let priceLines = [];
    let fibLines = [];
    let markers = [];
    let strongLines = [];
    let poolLines = [];
    let snapshot = null;
    let activeTf = null;
    const DEFAULT_CANDLE_LIMIT = 100;
    let candleLimit = DEFAULT_CANDLE_LIMIT; // null = dùng toàn bộ số nến sẵn có của TF
    const MAX_CANDLE_LIMIT = 1000000;
    let userRangeMain = null;
    let userAdjustedMain = false;
    let suppressRangeEventMain = false;
    const showFib = true; // luôn hiển thị Fib
    const showOB = true;  // luôn hiển thị Order Block
    let poolTf = null;
    let lastCandleTime = 0;
    let poolChart, poolCandle;
    let poolTrendSeries = {};
    let latestPools = [];
    let userRangePool = null;
    let userAdjustedPool = false;
    let suppressRangeEventPool = false;
    function syncCandleInputs(val) {
      const ids = ['candleLimit', 'poolCandleLimit'];
      ids.forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        el.value = val === null ? '' : String(val);
      });
    }

    function enableWheelOnlyOnPriceScale(chartInstance, el) {
      // Không chặn wheel để trang vẫn cuộn; zoom chỉ bật khi kéo trục giá (axisPressedMouseMove)
      if (!chartInstance || !el) return;
      el.addEventListener('wheel', () => {}, { passive: true });
    }

    function initChart() {
      const chartEl = document.getElementById('chart');
      chart = LightweightCharts.createChart(chartEl, {
        layout:{ background:{ color:'transparent' }, textColor:'#dfe7ff', fontFamily:'Space Grotesk' },
        grid:{ vertLines:{ color:'rgba(255,255,255,0.04)' }, horzLines:{ color:'rgba(255,255,255,0.04)' } },
        rightPriceScale:{ borderColor:'rgba(255,255,255,0.08)', scaleMargins:{ top:0.2, bottom:0.15 } },
        timeScale:{ borderColor:'rgba(255,255,255,0.08)', timeVisible:true, secondsVisible:false, barSpacing: 14, rightOffset: 8 },
        crosshair:{ mode: LightweightCharts.CrosshairMode.Normal },
        // Lăn chuột chỉ zoom trục giá (đã được filter ở listener), giữ chuột kéo để pan theo trục thời gian
        handleScroll: { mouseWheel: false, pressedMouseMove: true },
        // Tắt zoom bằng cuộn; cho phép kéo trục giá/time để co giãn
        handleScale: { mouseWheel: false, pinch: false, axisPressedMouseMove: { price: true, time: true } },
      });
      candleSeries = chart.addCandlestickSeries({
        upColor: palette.buy, downColor: palette.sell,
        borderUpColor: palette.buy, borderDownColor: palette.sell,
        wickUpColor: palette.buy, wickDownColor: palette.sell,
      });
      chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (suppressRangeEventMain) return;
        userRangeMain = range;
        userAdjustedMain = true;
      });
      enableWheelOnlyOnPriceScale(chart, chartEl);
    }

    function setCandles(candles) {
      if (!candles || !candles.length) return;
      const effLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(candles.length, candleLimit))
        : candles.length;
      const data = candles.slice(-effLimit).map(c => ({
        time: Math.floor(new Date(c.datetime).getTime()/1000),
        open: Number(c.open), high: Number(c.high), low: Number(c.low), close: Number(c.close)
      }));
      suppressRangeEventMain = true;
      candleSeries.setData(data);
      suppressRangeEventMain = false;
      lastCandleTime = data.length ? data[data.length - 1].time : 0;
      chart.timeScale().applyOptions({ barSpacing: 14, rightOffset: 8 });
      if (userAdjustedMain && userRangeMain) {
        chart.timeScale().setVisibleLogicalRange(userRangeMain);
      } else {
        chart.timeScale().fitContent();
      }
    }

    function clearPriceLines() {
      priceLines.forEach(l => candleSeries.removePriceLine(l));
      priceLines = [];
    }
    function clearFibLines() {
      fibLines.forEach(l => candleSeries.removePriceLine(l));
      fibLines = [];
    }
    function clearStrongLines() {
      strongLines.forEach(l => candleSeries.removePriceLine(l));
      strongLines = [];
    }
    function clearPoolLines() {
      poolLines.forEach(l => poolCandle && poolCandle.removePriceLine(l));
      poolLines = [];
    }
    function clearPoolTrendlines() {
      if (!poolChart) return;
      Object.values(poolTrendSeries || {}).forEach(series => {
        try {
          poolChart.removeSeries(series);
        } catch (e) {
          console.warn('Không thể gỡ trendline:', e);
        }
      });
      poolTrendSeries = {};
    }

    function computeTrendline(candles, opts = {}) {
      if (!Array.isArray(candles) || candles.length < 2) return null;
      const selector = typeof opts.valueSelector === 'function'
        ? opts.valueSelector
        : (c) => Number(c.close);
      const points = candles
        .map(c => ({
          t: Math.floor(new Date(c.datetime).getTime() / 1000),
          y: selector(c),
        }))
        .filter(p => Number.isFinite(p.t) && Number.isFinite(p.y));
      if (points.length < 2) return null;
      const n = points.length;
      const meanX = points.reduce((s, p) => s + p.t, 0) / n;
      const meanY = points.reduce((s, p) => s + p.y, 0) / n;
      let denom = 0;
      let num = 0;
      points.forEach(p => {
        const dx = p.t - meanX;
        num += dx * (p.y - meanY);
        denom += dx * dx;
      });
      if (denom === 0) return null;
      const slope = num / denom;
      const intercept = meanY - slope * meanX;
      const startX = points[0].t;
      const endX = points[points.length - 1].t;
      const startVal = intercept + slope * startX;
      const endVal = intercept + slope * endX;
      const line = [
        { time: startX, value: startVal },
        { time: endX, value: endVal },
      ];
      return {
        line,
        anchors: [
          { time: startX, value: startVal },
          { time: endX, value: endVal },
        ],
      };
    }

    function computeConservativeTrendline(candles, side) {
      // side: 'high' -> đường kháng cự; 'low' -> đường hỗ trợ
      const base = computeTrendline(candles, {
        valueSelector: side === 'high' ? (c) => Number(c.high) : (c) => Number(c.low),
      });
      if (!base || !base.line || base.line.length < 2) return base;
      const points = (candles || []).map(c => ({
        x: Math.floor(new Date(c.datetime).getTime() / 1000),
        y: side === 'high' ? Number(c.high) : Number(c.low),
      }));
      if (points.length < 2) return base;
      const x1 = base.line[0].time;
      const x2 = base.line[base.line.length - 1].time;
      const y1 = base.line[0].value;
      const y2 = base.line[base.line.length - 1].value;
      const slope = (y2 - y1) / Math.max(x2 - x1, 1e-9);
      const intercept = y1 - slope * x1;
      if (side === 'high') {
        const maxResidual = Math.max(...points.map(p => p.y - (slope * p.x + intercept)), 0);
        if (maxResidual > 0) {
          base.line = base.line.map(pt => ({ ...pt, value: pt.value + maxResidual }));
          base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + maxResidual }));
        }
      } else if (side === 'low') {
        const minResidual = Math.min(...points.map(p => p.y - (slope * p.x + intercept)), 0);
        if (minResidual < 0) {
          base.line = base.line.map(pt => ({ ...pt, value: pt.value + minResidual }));
          base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + minResidual }));
        }
      }
      return base;
    }

    function renderPoolTrendLegend(items, selectedTf) {
      const el = document.getElementById('poolTrendLegend');
      if (!el) return;
      el.innerHTML = '';
      el.style.color = 'var(--muted)';
      if (!items || !items.length) {
        const tfTxt = selectedTf ? ` (${selectedTf})` : '';
        el.textContent = `Trendline${tfTxt}: chưa đủ dữ liệu hoặc khung không hỗ trợ.`;
        return;
      }
      const title = document.createElement('span');
      title.textContent = `Trendline theo TF${selectedTf ? ` ${selectedTf}` : ''}:`;
      el.appendChild(title);
      items.forEach(({ label, color }) => {
        const span = document.createElement('span');
        span.style.display = 'inline-flex';
        span.style.alignItems = 'center';
        span.style.gap = '6px';
        span.style.fontSize = '12px';
        span.style.color = 'var(--muted)';
        const swatch = document.createElement('span');
        swatch.style.width = '12px';
        swatch.style.height = '3px';
        swatch.style.borderRadius = '6px';
        swatch.style.background = color;
        const txt = document.createElement('span');
        txt.textContent = label.toUpperCase();
        span.appendChild(swatch);
        span.appendChild(txt);
        el.appendChild(span);
      });
    }

    function renderPoolTrendlines(selectedTf, candlesOverride) {
      renderPoolTrendLegend([], selectedTf);
      clearPoolTrendlines();
      const tfSel = selectedTf || poolTf;
      if (!poolChart || !snapshot || !snapshot.timeframes || !tfSel) return;
      const trendMap = {
        '1w': { color: '#22d3ee', aliases: ['1w', 'W'] },
        '1d': { color: '#f97316', aliases: ['1d', '1day', '1D', 'D'] },
        '4h': { color: '#38bdf8', aliases: ['4h'] },
        '1h': { color: '#84cc16', aliases: ['1h'] },
        '45min': { color: '#c084fc', aliases: ['45min'] },
        '20min': { color: '#eab308', aliases: ['20min'] },
        '9min': { color: '#14b8a6', aliases: ['9min'] },
      };
      const keys = Object.keys(snapshot.timeframes || {});
      const legendItems = [];
      const addLineSeries = (key, color, res, labelTxt, markerLabel) => {
        if (!res || !res.line) return;
        const series = poolChart.addLineSeries({
          color,
          lineWidth: 3,
          priceLineVisible: false,
          lastValueVisible: true,
          crosshairMarkerVisible: false,
          lineStyle: LightweightCharts.LineStyle.Solid,
        });
        series.setData(res.line);
        const startAnchor = res.anchors && res.anchors[0];
        const endAnchor = res.anchors && res.anchors[res.anchors.length - 1];
        const markerData = [];
        if (startAnchor) {
          markerData.push({
            time: startAnchor.time,
            position: 'belowBar',
            color,
            shape: 'circle',
            text: `${markerLabel} START`,
          });
        }
        if (endAnchor) {
          markerData.push({
            time: endAnchor.time,
            position: 'aboveBar',
            color,
            shape: 'circle',
            text: `${markerLabel} END`,
          });
        }
        if (markerData.length) {
          series.setMarkers(markerData);
        }
        poolTrendSeries[key] = series;
        legendItems.push({ label: labelTxt, color });
      };
      const entry = Object.entries(trendMap).find(([, info]) => (info.aliases || []).includes(tfSel));
      if (!entry) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const [label, info] = entry;
      const dataKey = (info.aliases || []).find(a => keys.includes(a));
      if (!dataKey) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const allCandles = Array.isArray(candlesOverride) ? candlesOverride : snapshot.timeframes[dataKey];
      if (!Array.isArray(allCandles) || !allCandles.length) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const effLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(allCandles.length, candleLimit))
        : allCandles.length;
      const candlesTf = allCandles.slice(-effLimit);
      addLineSeries(label, info.color, computeTrendline(candlesTf), label, label.toUpperCase());
      // Conservative TL: dùng high (downtrend) và low (uptrend)
      addLineSeries(
        `${label}-ctl-high`,
        '#fb7185',
        computeConservativeTrendline(candlesTf, 'high'),
        `${label} CTL High`,
        `${label.toUpperCase()} CTL-H`
      );
      addLineSeries(
        `${label}-ctl-low`,
        '#22c55e',
        computeConservativeTrendline(candlesTf, 'low'),
        `${label} CTL Low`,
        `${label.toUpperCase()} CTL-L`
      );
      renderPoolTrendLegend(legendItems, tfSel);
    }

    function tfToSeconds(tf) {
      const map = {
        '9min': 540,
        '20min': 1200,
        '45min': 2700,
        '1h': 3600,
        '4h': 14400,
        '6h': 21600,
        '1d': 86400,
        '1day': 86400,
        '1D': 86400,
        'D': 86400,
        '1w': 604800,
        'W': 604800,
        '1M': 2592000,
        '1month': 2592000,
      };
      return map[tf] || 3600;
    }

    function renderMarkers(reversals, breakouts, tf) {
      if (!candleSeries) return;
      let mapped = [];
      // không offset để marker bám đúng nến
      let belowOffset = 0;
      let aboveOffset = 0;
      if (Array.isArray(reversals)) {
        mapped = mapped.concat(
          reversals.slice(0, 2).map(r => ({
            time: Math.floor(new Date(r.time).getTime()/1000),
            position: r.direction === 'buy' ? 'belowBar' : 'aboveBar',
            color: r.direction === 'buy' ? palette.buy : palette.sell,
            shape: r.direction === 'buy' ? 'arrowUp' : 'arrowDown',
            text: `Đảo chiều ${r.direction === 'buy' ? 'tăng' : 'giảm'}: ${r.pattern}`,
            offsetY: 0,
          }))
        );
      }
      if (Array.isArray(breakouts)) {
        const tfSec = tfToSeconds(tf || activeTf || '45min');
        const cutoff = lastCandleTime ? lastCandleTime - tfSec : null;
        mapped = mapped.concat(
          breakouts
            .map(b => {
              const t = Math.floor(new Date(b.time).getTime()/1000);
              return { ...b, _ts: t };
            })
            .filter(b => cutoff === null || b._ts >= cutoff)
            .slice(0, 2)
            .map(b => ({
              time: b._ts,
              position: b.direction === 'up' ? 'belowBar' : 'aboveBar',
              color: '#ffd166',
              shape: 'circle',
              text: `Break ${b.direction === 'up' ? 'lên' : 'xuống'} (OB ${b.zone_bias === 'sell' ? 'bán' : b.zone_bias === 'buy' ? 'mua' : ''}${b.zone_label ? ': ' + b.zone_label : ''})`,
              offsetY: 0,
            }))
        );
      }
      markers = mapped;
      candleSeries.setMarkers(markers);
    }

    function renderZones(zones) {
      clearPriceLines();
      if (!zones) return;
      const sorted = [...zones].sort((a,b) => a.lower - b.lower);
      const listEl = document.getElementById('zoneList');
      listEl.innerHTML = '';
      const kindColor = {
        accumulation: '#7ce7ac',
        distribution: '#ffb86c',
        sweep: '#ffd166',
        pivot: '#4da3ff',
        fib: '#80ffdb',
        orderblock: '#9c6ff7',
        impulse: '#ff6b6b',
      };
      sorted.forEach(z => {
        // Toggle ẩn/hiện Fib và Orderblock
        if (!showFib && z.kind === 'fib') return;
        if (!showOB && z.kind === 'orderblock') return;
        const color = kindColor[z.kind] || palette[z.bias] || palette.neutral;
        priceLines.push(candleSeries.createPriceLine({
          price: z.lower, color, lineStyle: LightweightCharts.LineStyle.Dotted, lineWidth:1, title: `${z.label||z.kind} - đáy`
        }));
        priceLines.push(candleSeries.createPriceLine({
          price: z.upper, color, lineStyle: LightweightCharts.LineStyle.Solid, lineWidth:2, title: `${z.label||z.kind} - đỉnh`
        }));
        const li = document.createElement('li');
        li.className = z.bias === 'buy' ? 'zone-buy' : z.bias === 'sell' ? 'zone-sell' : '';
        const biasText = z.bias === 'buy' ? 'mua' : z.bias === 'sell' ? 'bán' : 'trung lập';
        li.textContent = `${z.lower.toFixed(2)}–${z.upper.toFixed(2)} ${z.label || z.kind} [${z.kind}] (${biasText})`;
        listEl.appendChild(li);
      });
    }

    function renderFibs(fibs, weeklyFibs) {
      clearFibLines();
      clearStrongLines();
      const ul = document.getElementById('fibList');
      const ulWeek = document.getElementById('weeklyFibList');
      if (ul) ul.innerHTML = '';
      if (ulWeek) ulWeek.innerHTML = '';
      if (!fibs && !weeklyFibs) return;
      const describe = (kind, price) => {
        if (kind === 'Hồi quy') return `Nếu đang MUA: chờ hồi về ${price} để gom; nếu đang BÁN: chờ hồi lên ${price} để bán.`;
        return `Mục tiêu chốt lời/mở rộng sóng quanh ${price}.`;
      };
      const addLines = (list, color, targetUl, width=1, withLine=true) => {
        if (!list || !targetUl) return;
        list.forEach(f => {
          if (withLine) {
            fibLines.push(candleSeries.createPriceLine({
              price: f.price, color, lineStyle: LightweightCharts.LineStyle.Dashed, lineWidth:width
            }));
          }
          const li = document.createElement('li');
          const ptxt = Number(f.price).toFixed(2);
          const reason = f.reason || describe(f.kind, ptxt);
          li.textContent = `${f.label}: ${ptxt} (${f.kind}) – ${reason}`;
          targetUl.appendChild(li);
        });
      };
      addLines(fibs || [], 'rgba(77,163,255,0.7)', ul); // xanh thường
      // Weekly: chỉ hiện trong danh sách, không vẽ line trên chart để tránh rối
      addLines(weeklyFibs || [], 'rgba(255,184,108,0.9)', ulWeek, 1, false);
    }

    function renderStrongLevels(strongLevels) {
      clearStrongLines();
      const listEl = document.getElementById('strongLevelList');
      if (listEl) listEl.innerHTML = '';
      if (!Array.isArray(strongLevels)) return;
      strongLevels.forEach(s => {
        const isSupport = s.direction === 'support';
        const color = isSupport ? '#22c55e' : '#ff2d55';
        strongLines.push(candleSeries.createPriceLine({
          price: Number(s.price),
          color,
          lineWidth: 3,
          lineStyle: LightweightCharts.LineStyle.Dashed,
          title: `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${(Number(s.price)||0).toFixed(2)}`
        }));
        if (listEl) {
          const li = document.createElement('li');
          li.style.color = color;
          li.style.padding = '6px 8px';
          li.style.border = `1px solid ${color}`;
          li.style.borderRadius = '8px';
          li.style.background = isSupport ? 'rgba(34,197,94,0.12)' : 'rgba(255,45,85,0.12)';
          li.textContent = `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${(Number(s.price)||0).toFixed(2)} (${s.label||s.kind||''})`;
          listEl.appendChild(li);
        }
      });
    }

    function renderAnnotations(annos) {
      const ul = document.getElementById('annoList');
      ul.innerHTML = '';
      if (!annos) return;
      annos.forEach(txt => {
        const li = document.createElement('li');
        li.textContent = txt;
        ul.appendChild(li);
      });
    }

    function renderReactions(flags) {
      const ul = document.getElementById('reactionList');
      if (!ul) return;
      ul.innerHTML = '';
      const f = flags || {};
      // Ưu tiên hiển thị vùng theo plan tuần (key map) gần giá nhất
      let biasTxt = null;
      if (snapshot && Array.isArray(snapshot.plan_keys) && snapshot.plan_keys.length && snapshot.last_price) {
        const price = Number(snapshot.last_price);
        const nearest = [...snapshot.plan_keys]
          .map(k => ({ ...k, dist: Math.abs(price - Number(k.level ?? k.price ?? 0)) }))
          .sort((a,b)=>a.dist-b.dist)[0];
        if (nearest) {
          const li = document.createElement('li');
          biasTxt = nearest.kind === 'buy' ? 'mua' : nearest.kind === 'sell' ? 'bán' : 'trung lập';
          li.textContent = `Quan sát plan tuần: ${Number(nearest.level ?? nearest.price).toFixed(2)} (${nearest.note || ''} | bias ${biasTxt})`;
          li.style.color = '#7ce7ac';
          ul.appendChild(li);
        }
      } else if (snapshot && snapshot.reaction_zone) {
        const rz = snapshot.reaction_zone;
        const li = document.createElement('li');
        biasTxt = rz.bias === 'buy' ? 'mua' : rz.bias === 'sell' ? 'bán' : 'trung lập';
        const scoreParts = [];
        if (rz.score_total !== undefined && rz.score_total !== null) scoreParts.push(`Điểm: ${Number(rz.score_total).toFixed(1)}`);
        if (rz.score_buy !== undefined && rz.score_buy !== null && rz.bias === 'buy') scoreParts.push(`(mua ${Number(rz.score_buy).toFixed(1)})`);
        if (rz.score_sell !== undefined && rz.score_sell !== null && rz.bias === 'sell') scoreParts.push(`(bán ${Number(rz.score_sell).toFixed(1)})`);
        if (rz.readiness_pct !== undefined && rz.readiness_pct !== null) {
          scoreParts.push(`Ready: ${Number(rz.readiness_pct).toFixed(1)}%${rz.entry_ready ? ' ✅' : ''}`);
        }
        const scoreTxt = scoreParts.length ? ' • ' + scoreParts.join(' ') : '';
        li.textContent = `Quan sát vùng: ${Number(rz.lower).toFixed(2)}–${Number(rz.upper).toFixed(2)} (${rz.label || rz.bias} | bias ${biasTxt})${scoreTxt}`;
        li.style.color = '#7ce7ac';
        ul.appendChild(li);
      }
      const items = [
        { key:'wick_touch', label:'Nến râu dài: giá thử phá vùng nhưng bị từ chối (pinbar/hammer/shooting star)' },
        { key:'structure_flip', label:'Đổi cấu trúc khung nhỏ sau khi chạm vùng' },
        { key:'sweep_reject', label:'Quét xuyên nhưng đóng trong vùng' },
        { key:'range_contraction', label:'Đà suy yếu / biên độ co lại trong vùng' },
        { key:'compression', label:'Độ nén thấp, dễ nhảy mạnh (VAR)' },
        { key:'volume_fade', label:'Volume hạ nhiệt sau spike' },
        { key:'structure_break', label:'Phá đáy/đỉnh vi mô nhịp trước' },
        { key:'volume_spike', label:'Spike khối lượng/tick rồi lùi lại' },
        { key:'volume_reject', label:'Quét VAH/VAL rồi đóng trong value area' },
        { key:'trend_align', label:'Bias vùng trùng hướng EMA' },
        { key:'trend_counter', label:'Bias vùng ngược EMA' },
        { key:'failed_break', label:'Đóng cửa vượt vùng 1–2 nến (phản ứng thất bại)' },
        { key:'reversal_signal', label:'Nến đảo chiều/engulfing gần mép vùng' },
        { key:'bos_volume', label:'Break cấu trúc khung nhỏ kèm volume cao' },
        { key:'time_in_zone', label:'Giá nằm trong vùng lâu (>=4/10 bar)' },
        { key:'confluence', label:'Trùng Fib/Order Block' },
      ];
      // Retest: hiển thị trạng thái riêng
      const liRetest = document.createElement('li');
      if (f.retest_success) {
        liRetest.textContent = '✅ Retest mép vùng thành công';
      } else if (f.retest_fail) {
        liRetest.textContent = '✅ Retest mép vùng thất bại';
      } else {
        liRetest.textContent = '❌ Chưa có retest mép vùng';
      }
      ul.appendChild(liRetest);
      items.forEach(it => {
        const li = document.createElement('li');
        const ok = !!f[it.key];
        const biasHint = biasTxt ? ` (nghiêng ${biasTxt})` : '';
        li.textContent = `${ok ? '✅' : '❌'} ${it.label}${biasHint}`;
        ul.appendChild(li);
      });
    }

    function renderPlanAlerts(alerts) {
      const ul = document.getElementById('planAlertList');
      if (!ul) return;
      ul.innerHTML = '';
      if (!alerts || !alerts.length) {
        const li = document.createElement('li');
        li.textContent = 'Không có cảnh báo theo plan.';
        li.style.color = '#8292b4';
        ul.appendChild(li);
        return;
      }
      alerts.slice(0, 12).forEach(txt => {
        const li = document.createElement('li');
        li.textContent = txt;
        ul.appendChild(li);
      });
    }

    function renderPlanKeys(keys) {
      const ul = document.getElementById('planKeyList');
      if (!ul) return;
      ul.innerHTML = '';
      if (!keys || !keys.length) {
        const li = document.createElement('li');
        li.textContent = 'Chưa có key map tuần.';
        li.style.color = '#8292b4';
        ul.appendChild(li);
        return;
      }
      keys.forEach(k => {
        const li = document.createElement('li');
        const kind = k.kind === 'buy' ? 'BUY' : k.kind === 'sell' ? 'SELL' : 'PLAN';
        li.textContent = `[${kind}] ${k.level ?? k.price ?? '-'}: ${k.note || ''}`;
        ul.appendChild(li);
      });
    }

    function updateBadges(snap) {
      const liveBias = (latestAutoStatus && latestAutoStatus.bias) ? latestAutoStatus.bias : snap.bias;
      document.getElementById('biasBadge').textContent = `Xu hướng chính: ${liveBias}`;
      document.getElementById('trendBadge').textContent = `H4/H1: ${snap.trend_h4} / ${snap.trend_h1}`;
      const price = snap.last_price ? Number(snap.last_price).toFixed(2) : '-';
      document.getElementById('priceBadge').textContent = `Giá hiện tại: ${price}`;
      const sweepEl = document.getElementById('sweepNote');
      if (snap.sweep_note && snap.sweep_note.note) {
        sweepEl.style.display = 'block';
        sweepEl.textContent = snap.sweep_note.note;
      } else {
        sweepEl.style.display = 'none';
      }
    }

    function buildTfSwitch(timeframes) {
      const tfSwitch = document.getElementById('tfSwitch');
      tfSwitch.innerHTML = '';
      const order = ['9min','20min','45min','1h','4h','6h','1d','1day','1D','D','1w','W','1M'];
      const tfIdx = (tf) => {
        const i = order.indexOf(tf);
        return i >= 0 ? i : order.length;
      };
      const tfs = Object.keys(timeframes || {}).sort((a,b) => tfIdx(a) - tfIdx(b));
      if (tfs.length === 0) {
        tfSwitch.innerHTML = '<span style="color:#ff7e67;font-weight:600;">Không có dữ liệu timeframes</span>';
        candleSeries.setData([]);
        candleSeries.setMarkers([]);
        return;
      }
      const selectedTf = (activeTf && tfs.includes(activeTf))
        ? activeTf
        : (timeframes['9min'] ? '9min' : tfs[0]);
      const candleInput = document.getElementById('candleLimit');
      tfs.forEach(tf => {
        const btn = document.createElement('button');
        btn.textContent = tf;
        btn.dataset.tf = tf;
        btn.onclick = () => {
          activeTf = tf;
          document.querySelectorAll('#tfSwitch button').forEach(b => b.classList.toggle('active', b.dataset.tf === tf));
          const total = (timeframes[tf] || []).length;
          if (!Number.isFinite(candleLimit) || candleLimit > total) {
            candleLimit = total;
            syncCandleInputs(candleLimit);
          }
          setCandles(timeframes[tf]);
          const zones = snapshot?.zones_by_tf?.[tf] || snapshot?.zones;
          const fibs = snapshot?.fib_levels_by_tf?.[tf] || snapshot?.fib_levels;
          const strong = snapshot?.strong_levels_by_tf?.[tf] || snapshot?.strong_levels;
          renderZones(zones);
          renderFibs(fibs, snapshot?.weekly_fib_levels);
          renderStrongLevels(strong);
          const ann = snapshot?.annotations_by_tf?.[tf] || snapshot?.annotations;
          renderAnnotations(ann);
          renderReactions(snapshot?.reaction_flags);
          const revs = snapshot?.last_reversals_by_tf?.[tf] || snapshot?.last_reversals || [];
          const br = snapshot?.breakouts_by_tf?.[tf] || snapshot?.breakouts || [];
          renderMarkers(revs, br, tf);
        };
        tfSwitch.appendChild(btn);
      });
      activeTf = selectedTf;
      const btnDefault = [...tfSwitch.querySelectorAll('button')].find(b => b.dataset.tf === selectedTf);
      if (btnDefault) btnDefault.classList.add('active');
      const totalDefault = (timeframes[selectedTf] || []).length;
      if (!Number.isFinite(candleLimit) || candleLimit > totalDefault) {
        candleLimit = totalDefault;
        syncCandleInputs(candleLimit);
      }
      setCandles(timeframes[selectedTf]);
      const zonesInit = snapshot?.zones_by_tf?.[selectedTf] || snapshot?.zones;
      const fibsInit = snapshot?.fib_levels_by_tf?.[selectedTf] || snapshot?.fib_levels;
      const strongInit = snapshot?.strong_levels_by_tf?.[selectedTf] || snapshot?.strong_levels;
      renderZones(zonesInit);
      renderFibs(fibsInit, snapshot?.weekly_fib_levels);
      renderStrongLevels(strongInit);
      const annInit = snapshot?.annotations_by_tf?.[selectedTf] || snapshot?.annotations;
      renderAnnotations(annInit);
        renderReactions(snapshot?.reaction_flags);
        renderPlanAlerts(snapshot?.plan_alerts_all || snapshot?.plan_alerts);
        renderPlanKeys(snapshot?.plan_keys);
        const revsInit = snapshot?.last_reversals_by_tf?.[selectedTf] || snapshot?.last_reversals || [];
        const brInit = snapshot?.breakouts_by_tf?.[selectedTf] || snapshot?.breakouts || [];
        renderMarkers(revsInit, brInit, selectedTf);
      // giữ nguyên số nến đã chọn
      syncCandleInputs(candleLimit);
    }

    function setupCandleLimitInput() {
      const inputs = [
        { id: 'candleLimit' },
        { id: 'poolCandleLimit' },
      ].map(({ id }) => ({ id, el: document.getElementById(id) }))
       .filter(x => x.el);
      const buttons = [
        { id: 'applyLimit', inputId: 'candleLimit' },
        { id: 'applyPoolLimit', inputId: 'poolCandleLimit' },
      ].map(({ id, inputId }) => ({ el: document.getElementById(id), inputId }))
       .filter(x => x.el);

      function apply(fromInput) {
        const val = parseInt(fromInput.value, 10);
        if (Number.isFinite(val) && val >= 10 && val <= MAX_CANDLE_LIMIT) {
          candleLimit = val;
        } else if (fromInput.value.trim() === '') {
          candleLimit = null; // all
        } else {
          return;
        }
        syncCandleInputs(candleLimit);
        if (snapshot && snapshot.timeframes) {
          const tfList = Object.keys(snapshot.timeframes);
          const tf = activeTf && snapshot.timeframes[activeTf] ? activeTf : tfList[0];
          if (tf) {
            activeTf = tf;
            setCandles(snapshot.timeframes[tf]);
            renderMarkers(snapshot.last_reversals, snapshot.breakouts);
          }
        }
        if (fromInput.id === 'poolCandleLimit' || activeScreen === 'pools') {
          const selectedTf = poolTf || activeTf || '9min';
          if (!snapshot || !latestPools || !latestPools.length) {
            loadSnapshot().then(() => loadPools(selectedTf));
          } else {
            loadPools(selectedTf);
          }
        } else if (snapshot && poolChart) {
          renderPoolChart(poolTf || activeTf || '9min', latestPools);
        }
      }

      inputs.forEach(({ el }) => {
        el.addEventListener('change', () => apply(el));
        el.addEventListener('keyup', (e) => {
          if (e.key === 'Enter') apply(el);
        });
      });
      buttons.forEach(({ el, inputId }) => {
        el.addEventListener('click', () => {
          const targetInput = inputs.find(inp => inp.id === inputId)?.el || inputs[0]?.el;
          if (targetInput) apply(targetInput);
        });
      });

      // sync initial values
      syncCandleInputs(candleLimit);
    }

    let activeScreen = 'trading';
    let snapshotLoadedRevision = -1;
    let poolsLoadedRevision = -1;

    async function loadSnapshot() {
      const revision = paperSelectionRevision;
      try {
        const res = await fetch('/api/snapshot');
        if (!res.ok) {
          const txt = await res.text();
          throw new Error(txt || `Lỗi tải dữ liệu (${res.status})`);
        }
        const snap = await res.json();
        if (revision !== paperSelectionRevision) return;
        snapshot = snap;
        snapshotLoadedRevision = revision;
        if (activeScreen === 'analysis') {
          if (!chart) initChart();
          buildTfSwitch(snap.timeframes);
          const currentTf = activeTf || Object.keys(snap.timeframes || {})[0];
          const zones = snap.zones_by_tf?.[currentTf] || snap.zones;
          const fibs = snap.fib_levels_by_tf?.[currentTf] || snap.fib_levels;
          const strong = snap.strong_levels_by_tf?.[currentTf] || snap.strong_levels;
          const ann = snap.annotations_by_tf?.[currentTf] || snap.annotations;
          renderZones(zones);
          renderFibs(fibs, snap.weekly_fib_levels);
          renderStrongLevels(strong);
          renderAnnotations(ann);
          renderReactions(snap.reaction_flags);
          const revs = snap.last_reversals_by_tf?.[currentTf] || snap.last_reversals || [];
          renderMarkers(revs, snap.breakouts, currentTf);
        }
        updateBadges(snap);
        const errBox = document.getElementById('errorBox');
        errBox.style.display = 'none';
        errBox.textContent = '';
      } catch (e) {
        if (revision !== paperSelectionRevision) return;
        console.error('Không tải được snapshot', e);
        clearAnalysisView();
        const errBox = document.getElementById('errorBox');
        errBox.style.display = 'block';
        errBox.textContent = 'Không tải được snapshot: ' + (e?.message || e);
      }
    }

    setupCandleLimitInput();
    setInterval(() => {
      if (sharedSymbolReady && activeScreen === 'analysis') {
        loadSnapshot();
      }
    }, 20000);

    function clearAnalysisView() {
      snapshot = null;
      latestPools = [];
      snapshotLoadedRevision = -1;
      poolsLoadedRevision = -1;
      if (candleSeries) {
        candleSeries.setData([]);
        candleSeries.setMarkers([]);
      }
      if (poolCandle) poolCandle.setData([]);
      clearPriceLines();
      clearFibLines();
      clearStrongLines();
      clearPoolLines();
      clearPoolTrendlines();
      renderZones([]);
      renderFibs([], []);
      renderStrongLevels([]);
      renderAnnotations([]);
      renderReactions({});
      renderPlanAlerts([]);
      renderPlanKeys([]);
      renderMarkers([], [], activeTf);
    }

    async function loadPools(tf) {
      const revision = paperSelectionRevision;
      const cardEl = document.getElementById('poolDashboardCard');
      const tableWrap = document.getElementById('poolTableWrap');
      const err = document.getElementById('poolError');
      const body = document.getElementById('poolBody');
      const stateEl = document.getElementById('poolState');
      if (err) { err.textContent = ''; }
      if (body) { body.innerHTML = ''; }
      try {
        const res = await fetch(`/api/liquidity-pools?tf=${encodeURIComponent(tf||poolTf||'9min')}`);
        if (!res.ok) throw new Error(await res.text());
        const data = await res.json();
        if (revision !== paperSelectionRevision) return;
        const availTfs = Array.isArray(data.available_timeframes) ? data.available_timeframes : [];
        poolTf = data.timeframe || tf || poolTf;
        renderPoolTfSwitch(availTfs);
        const pools = (data.pools || []).filter(
          p => Number.isFinite(Number(p.lower)) && Number.isFinite(Number(p.upper)) && Number(p.upper) >= Number(p.lower)
        );
        latestPools = pools;
        const state = data.state || {};
        if (!availTfs.length && !pools.length) {
          if (cardEl) cardEl.style.display = 'none';
          renderPoolChart(poolTf, []);
          return;
        }
        if (cardEl) cardEl.style.display = '';
        if (tableWrap) {
          tableWrap.style.display = pools.length ? '' : 'none';
        }
        if (body && pools.length) {
          const kindMap = {
            swing: 'Swing (Đỉnh/Đáy)',
            pivot: 'Điểm xoay (Pivot)',
            accumulation: 'Range tích luỹ',
            distribution: 'Vùng phân phối',
            sweep: 'Quét thanh khoản',
            orderblock: 'Order Block',
            impulse: 'Nến xung lực',
            fib: 'Fibonacci',
          };
          const biasMap = {
            buy: '<span style="color:#7ce7ac;font-weight:600;">Mua</span>',
            sell: '<span style="color:#ff7e67;font-weight:600;">Bán</span>',
            neutral: '<span class="muted">Trung lập</span>',
          };
          pools.slice(0, 20).forEach(p => {
            const tr = document.createElement('tr');
            const kindLabel = p.label || kindMap[p.kind] || p.kind;
            const distAtrTxt =
              p.distance_atr !== null && p.distance_atr !== undefined && Number.isFinite(Number(p.distance_atr))
                ? `${Number(p.distance_atr).toFixed(2)} ATR`
                : '-';
            tr.innerHTML = `
              <td>${kindLabel}</td>
              <td>${Number(p.lower).toFixed(2)}–${Number(p.upper).toFixed(2)}</td>
              <td>${biasMap[p.bias] || p.bias || '-'}</td>
              <td>${Number(p.distance_abs || 0).toFixed(2)}</td>
              <td>${distAtrTxt}</td>
              <td>${p.hit_count ?? 0}</td>
              <td>${p.in_range ? '<span style="color:#7ce7ac;font-weight:600;">Trong vùng</span>' : '<span class="muted">Chờ chạm</span>'}</td>
            `;
            body.appendChild(tr);
          });
        }
        if (stateEl) {
          const parts = [];
          if (poolTf) parts.push(`[${poolTf}]`);
          if (Number.isFinite(Number(state.last_price)) && Number(state.last_price) > 0) {
            parts.push(`Giá: ${Number(state.last_price).toFixed(2)}`);
          }
          if (Number.isFinite(Number(state.atr_current)) && Number(state.atr_current) > 0) {
            parts.push(`ATR: ${Number(state.atr_current).toFixed(2)}`);
          }
          if (Number.isFinite(Number(state.tick_vs_avg)) && Number(state.tick_vs_avg) > 0) {
            parts.push(`Dòng tiền (Tick vs TB): ${Number(state.tick_vs_avg).toFixed(2)}x`);
          }
          if (!pools.length) {
            parts.push('Chưa có vùng thanh khoản đủ điều kiện ở khung này');
          }
          stateEl.textContent = parts.join(' • ');
          stateEl.style.display = parts.length ? '' : 'none';
        }
        poolsLoadedRevision = revision;
        if (activeScreen === 'pools') {
          renderPoolChart(poolTf, pools);
        }
      } catch (e) {
        if (revision !== paperSelectionRevision) return;
        latestPools = [];
        clearPoolLines();
        clearPoolTrendlines();
        if (poolCandle) poolCandle.setData([]);
        if (tableWrap) tableWrap.style.display = 'none';
        if (err) err.textContent = 'Không tải được pools: ' + (e?.message || e);
      }
    }

    function renderPoolTfSwitch(tfs) {
      const targets = ['poolTfSwitch', 'poolChartTfSwitch']
        .map(id => document.getElementById(id))
        .filter(Boolean);
      if (!targets.length) return;
      const order = ['9min','20min','45min','1h','4h','6h','1d','1day','1D','D','1w','W','1M'];
      const tfIdx = (tf) => {
        const i = order.indexOf(tf);
        return i >= 0 ? i : order.length;
      };
      const list = Array.isArray(tfs)
        ? [...tfs].sort((a,b)=>tfIdx(a)-tfIdx(b))
        : ['9min','20min','45min','1h','4h','1d'];
      targets.forEach(wrap => {
        wrap.innerHTML = '';
        wrap.style.display = list.length ? 'flex' : 'none';
        list.forEach(tf => {
          const btn = document.createElement('button');
          btn.textContent = tf;
          btn.className = 'pill';
          btn.style.cursor = 'pointer';
          btn.onclick = () => {
            poolTf = tf;
            renderPoolTfSwitch(list);
            loadPools(tf);
          };
          if (tf === poolTf) btn.style.background = 'rgba(124,231,172,0.2)';
          wrap.appendChild(btn);
        });
      });
    }

    renderPoolTfSwitch();

    function initPoolChart() {
      const el = document.getElementById('poolChart');
      if (!el || poolChart) return;
      poolChart = LightweightCharts.createChart(el, {
        layout:{ background:{ color:'transparent' }, textColor:'#dfe7ff', fontFamily:'Space Grotesk' },
        grid:{ vertLines:{ color:'rgba(255,255,255,0.04)' }, horzLines:{ color:'rgba(255,255,255,0.04)' } },
        rightPriceScale:{ borderColor:'rgba(255,255,255,0.08)', scaleMargins:{ top:0.1, bottom:0.1 } },
        timeScale:{ borderColor:'rgba(255,255,255,0.08)', timeVisible:true, secondsVisible:false },
        handleScroll: { mouseWheel: false, pressedMouseMove: true },
        // Tắt zoom bằng cuộn; cho phép kéo trục giá/time để co giãn
        handleScale: { mouseWheel: false, pinch: false, axisPressedMouseMove: { price: true, time: true } },
      });
      poolCandle = poolChart.addCandlestickSeries({
        upColor: '#7ce7ac', downColor: '#ff7e67',
        borderUpColor: '#7ce7ac', borderDownColor: '#ff7e67',
        wickUpColor: '#7ce7ac', wickDownColor: '#ff7e67',
      });
      poolChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (suppressRangeEventPool) return;
        userRangePool = range;
        userAdjustedPool = true;
      });
      enableWheelOnlyOnPriceScale(poolChart, el);
    }

    function renderPoolChart(tf, pools) {
      if (!snapshot || !snapshot.timeframes) {
        clearPoolTrendlines();
        renderPoolTrendLegend([], tf);
        return;
      }
      const candles = snapshot.timeframes[tf];
      if (!candles || !candles.length) {
        clearPoolTrendlines();
        renderPoolTrendLegend([], tf);
        return;
      }
      initPoolChart();
      const effPoolLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(candles.length, candleLimit))
        : candles.length;
      const dataSlice = candles.slice(-effPoolLimit);
      const data = dataSlice.map(c => ({
        time: Math.floor(new Date(c.datetime).getTime()/1000),
        open: Number(c.open), high: Number(c.high), low: Number(c.low), close: Number(c.close)
      }));
      suppressRangeEventPool = true;
      poolCandle.setData(data);
      suppressRangeEventPool = false;
      if (userAdjustedPool && userRangePool) {
        poolChart.timeScale().setVisibleLogicalRange(userRangePool);
      }
      renderPoolTrendlines(tf, dataSlice);
      clearPoolLines();
      if (Array.isArray(pools)) {
        pools.slice(0, 30).forEach(p => {
          const color = p.bias === 'buy' ? '#22c55e' : p.bias === 'sell' ? '#ff2d55' : '#4da3ff';
          poolLines.push(poolCandle.createPriceLine({
            price: Number(p.lower),
            color,
            lineStyle: LightweightCharts.LineStyle.Dotted,
            lineWidth: 1,
            title: `${p.label} - đáy`,
          }));
          poolLines.push(poolCandle.createPriceLine({
            price: Number(p.upper),
            color,
            lineStyle: LightweightCharts.LineStyle.Solid,
            lineWidth: 2,
            title: `${p.label} - đỉnh`,
          }));
        });
      }
      // Vẽ key map plan tuần trên biểu đồ pool để dễ quan sát mốc giá
      if (Array.isArray(snapshot.plan_keys)) {
        snapshot.plan_keys.slice(0, 24).forEach(k => {
          const color = k.kind === 'buy' ? '#16a34a' : k.kind === 'sell' ? '#dc2626' : '#4da3ff';
          const title = `[PLAN ${k.kind ? k.kind.toUpperCase() : ''}] ${k.level ?? k.price ?? ''}`;
          poolLines.push(poolCandle.createPriceLine({
            price: Number(k.level ?? k.price),
            color,
            lineStyle: LightweightCharts.LineStyle.Dashed,
            lineWidth: 1,
            title,
          }));
        });
      }
    }

    let paperStatus = null;
    let sharedSymbolReady = false;
    let paperSymbolsReady = false;
    let cachedSymbols = null;
    let paperPreviewRequest = null;
    let paperLoadPromise = null;
    let paperLoadRevision = null;
    let paperSelectionRevision = 0;

    async function paperRequest(url, options = {}) {
      const response = await fetch(url, options);
      if (!response.ok) {
        let detail = '';
        const body = await response.text();
        try {
          detail = JSON.parse(body).detail || '';
        } catch (_) {
          detail = body;
        }
        throw new Error(detail || `Yêu cầu thất bại (${response.status})`);
      }
      return response.json();
    }

    const MANUAL_SL_TP_OFFSET = 10;
    let manualSlEdited = false;
    let manualTpEdited = false;

    function getCurrentManualReferencePrice() {
      const side = document.getElementById('paperSide')?.value || 'buy';
      if (paperStatus) {
        const quotePrice = Number(side === 'buy' ? paperStatus.ask : paperStatus.bid);
        if (Number.isFinite(quotePrice) && quotePrice > 0) return quotePrice;
      }
      const fallback = Number(snapshot?.last_price);
      return Number.isFinite(fallback) && fallback > 0 ? fallback : null;
    }

    function updateHeaderFromRealtime() {
      if (paperStatus) {
        const bid = Number(paperStatus.bid);
        const ask = Number(paperStatus.ask);
        if (Number.isFinite(bid) && bid > 0) {
          const txt = Number.isFinite(ask) && ask > 0
            ? `${bid.toFixed(2)} / ${ask.toFixed(2)}`
            : bid.toFixed(2);
          document.getElementById('priceBadge').textContent = `Giá hiện tại: ${txt}`;
        }
      }
      if (latestAutoStatus) {
        const bias = latestAutoStatus.bias || '-';
        const localBias = latestAutoStatus.local_bias || '-';
        document.getElementById('biasBadge').textContent = `Xu hướng chính: ${bias}`;
        document.getElementById('trendBadge').textContent = `Setup/Macro: ${localBias} / ${bias}`;
      }
    }

    function syncManualSlTp(force = false) {
      if (!force && paperPreviewRequest) return;
      const refPrice = getCurrentManualReferencePrice();
      if (refPrice === null) return;
      const side = document.getElementById('paperSide')?.value || 'buy';
      const slInput = document.getElementById('paperStopLoss');
      const tpInput = document.getElementById('paperTakeProfit');
      if (!slInput || !tpInput) return;
      const sl = side === 'buy' ? refPrice - MANUAL_SL_TP_OFFSET : refPrice + MANUAL_SL_TP_OFFSET;
      const tp = side === 'buy' ? refPrice + MANUAL_SL_TP_OFFSET : refPrice - MANUAL_SL_TP_OFFSET;
      if (force || !manualSlEdited || slInput.value.trim() === '') {
        slInput.value = sl.toFixed(2);
      }
      if (force || !manualTpEdited || tpInput.value.trim() === '') {
        tpInput.value = tp.toFixed(2);
      }
    }

    function paperPayload() {
      syncManualSlTp(false);
      const slVal = document.getElementById('paperStopLoss').value.trim();
      const tpVal = document.getElementById('paperTakeProfit').value.trim();
      return {
        symbol: document.getElementById('paperSymbol').value,
        side: document.getElementById('paperSide').value,
        volume: document.getElementById('paperVolume').value,
        stop_loss: slVal === '' ? null : slVal,
        take_profit: tpVal === '' ? null : tpVal,
      };
    }

    function clearPaperPreview() {
      paperPreviewRequest = null;
      document.getElementById('paperOpen').disabled = true;
      document.getElementById('paperPreviewResult').textContent = '';
    }

    function appendPaperCell(row, value) {
      const cell = document.createElement('td');
      cell.textContent = value === null || value === undefined ? '-' : String(value);
      row.appendChild(cell);
      return cell;
    }

    function renderPaperSymbols(symbols, selectedSymbol) {
      const select = document.getElementById('paperSymbol');
      select.replaceChildren();
      symbols.forEach(item => {
        const option = document.createElement('option');
        option.value = item.symbol;
        option.disabled = !item.supported;
        option.textContent = item.supported
          ? item.symbol
          : `${item.symbol} — chưa hỗ trợ: ${item.reason || 'metadata không hợp lệ'}`;
        if (!item.supported) option.title = item.reason || '';
        select.appendChild(option);
      });
      if (symbols.some(item => item.symbol === selectedSymbol)) {
        select.value = selectedSymbol;
      }
    }

    function renderPaperAccount(account) {
      const target = document.getElementById('paperAccount');
      target.replaceChildren();
      [
        ['Số dư', account.balance],
        ['Equity', account.equity],
        ['Margin đã dùng', account.margin_used],
        ['Margin khả dụng', account.margin_available],
        ['Đòn bẩy ảo', `1:${account.leverage}`],
      ].forEach(([label, value]) => {
        const stat = document.createElement('span');
        stat.className = 'stat';
        const strong = document.createElement('strong');
        strong.textContent = `${label}: ${value}`;
        stat.appendChild(strong);
        target.appendChild(stat);
      });
    }

    function renderPaperPositions(positions) {
      const body = document.getElementById('paperPositions');
      body.replaceChildren();
      positions.forEach(position => {
        const row = document.createElement('tr');
        appendPaperCell(row, position.symbol);
        appendPaperCell(row, position.side);
        appendPaperCell(row, position.volume);
        appendPaperCell(row, position.entry_price);
        appendPaperCell(row, position.stop_loss);
        appendPaperCell(row, position.take_profit);
        appendPaperCell(row, position.unrealized_pnl ?? position.quote_error ?? '-');
        const action = document.createElement('td');
        const closeButton = document.createElement('button');
        closeButton.type = 'button';
        closeButton.className = 'paper-button danger';
        closeButton.textContent = 'Đóng';
        closeButton.addEventListener('click', async () => {
          closeButton.disabled = true;
          try {
            await paperRequest(`/api/paper/positions/${encodeURIComponent(position.position_id)}/close`, {
              method: 'POST',
            });
            document.getElementById('paperError').textContent = '';
            await loadPaper();
          } catch (error) {
            document.getElementById('paperError').textContent = `Không đóng được vị thế: ${error.message}`;
            closeButton.disabled = false;
          }
        });
        action.appendChild(closeButton);
        row.appendChild(action);
        body.appendChild(row);
      });
    }

    function renderPaperHistory(trades) {
      const body = document.getElementById('paperHistory');
      body.replaceChildren();
      const reasons = { manual: 'Đóng thủ công', stop_loss: 'Stop Loss', take_profit: 'Take Profit' };
      trades.forEach(trade => {
        const row = document.createElement('tr');
        appendPaperCell(row, trade.symbol);
        appendPaperCell(row, trade.side);
        appendPaperCell(row, trade.volume);
        appendPaperCell(row, trade.entry_price);
        appendPaperCell(row, trade.exit_price);
        appendPaperCell(row, reasons[trade.reason] || trade.reason);
        appendPaperCell(row, trade.realized_pnl);
        body.appendChild(row);
      });
    }

    let autoEnableAction = 'enable';
    let autoControlPending = false;
    let autoControlRevision = 0;
    let latestAutoStatus = null;

    function renderAutoStatus(status) {
      latestAutoStatus = status;
      if (status.bias) {
        const biasBadge = document.getElementById('biasBadge');
        if (biasBadge) biasBadge.textContent = `Xu hướng chính: ${status.bias}`;
      }
      [
        ['mode', status.mode],
        ['symbol', status.symbol],
        ['bias', status.bias],
        ['setup_stage', status.setup_stage],
        ['day_pnl', status.day_pnl],
        ['daily_loss_limit', status.daily_loss_limit],
        ['entry_block_reason', status.entry_block_reason],
        ['history_state', status.history_state],
        ['history_attempt', status.history_attempt],
        ['history_progress', status.history_progress],
        ['history_error', status.history_error],
        ['local_bias', status.local_bias],
        ['displacement_mult', status.displacement_mult],
        ['trigger_atr', status.trigger_atr !== null && status.trigger_atr !== undefined ? `${status.trigger_atr} (${status.trigger_tf || '3m'})` : '-'],
        ['displacement_threshold', status.displacement_threshold !== null && status.displacement_threshold !== undefined ? `${status.displacement_threshold} giá (${status.displacement_mult}x ATR)` : '-'],
        ['setup_atr', status.setup_atr !== null && status.setup_atr !== undefined ? `${status.setup_atr} (${status.setup_tf || '9m'})` : '-'],
        ['advisory_h4_bias', status.advisory_h4_bias],
        ['cycle_snapshot', status.cycle_snapshot],
        ['latest_gate', status.latest_gate],
        ['fills_per_hour', status.fills_per_hour],
        ['cycles_per_hour', status.cycles_per_hour],
        ['funnel_counts', status.funnel_counts],
        ['diagnostics', status.diagnostics],
      ].forEach(([field, value]) => {
        const el = document.getElementById(`auto-${field}`);
        if (el) {
          el.textContent =
            value === null || value === undefined || value === ''
              ? '-'
              : (typeof value === 'object' ? JSON.stringify(value) : String(value));
        }
      });
      const cycle = status.cycle_snapshot || {};
      [
        ['cycle_fill_count', cycle.fill_count],
        ['cycle_planned_loss_to_stop', cycle.planned_loss_to_stop],
        ['cycle_actual_realized_pnl', cycle.actual_realized_pnl],
        ['cycle_stop_loss', cycle.stop_loss],
        ['cycle_take_profit', cycle.take_profit],
      ].forEach(([field, value]) => {
        const el = document.getElementById(`auto-${field}`);
        if (el) {
          el.textContent =
            value === null || value === undefined || value === '' ? '-' : String(value);
        }
      });
      const isCycleActive = Boolean(
        status.cycle_snapshot && status.cycle_snapshot.status === 'active'
      );
      const dispInput = document.getElementById('autoDisplacementMult');
      if (dispInput && status.displacement_mult !== undefined && !dispInput.matches(':focus')) {
        dispInput.value = status.displacement_mult;
        dispInput.disabled = isCycleActive;
      }
      const triggerSelect = document.getElementById('autoTriggerTf');
      const setupSelect = document.getElementById('autoSetupTf');
      const macroSelect = document.getElementById('autoMacroTf');
      const applyTfBtn = document.getElementById('applyCustomTfBtn');
      if (triggerSelect && status.trigger_tf && !triggerSelect.matches(':focus')) {
        triggerSelect.value = status.trigger_tf;
        triggerSelect.disabled = isCycleActive;
      }
      if (setupSelect && status.setup_tf && !setupSelect.matches(':focus')) {
        setupSelect.value = status.setup_tf;
        setupSelect.disabled = isCycleActive;
      }
      if (macroSelect && status.macro_tf && !macroSelect.matches(':focus')) {
        macroSelect.value = status.macro_tf;
        macroSelect.disabled = isCycleActive;
      }
      if (applyTfBtn) {
        applyTfBtn.disabled = isCycleActive;
      }
      const tfStatEl = document.getElementById('auto-timeframe_preset');
      if (tfStatEl) {
        const tr = status.trigger_tf || '3min';
        const st = status.setup_tf || '9min';
        const mc = status.macro_tf || '1h';
        tfStatEl.textContent = `${tr} / ${st} / ${mc}`;
      }
      const historyLabels = {
        checking: 'Đang kiểm tra',
        backfilling: 'Đang backfill',
        ready: 'Đã đủ dữ liệu',
        unavailable: 'Chưa đủ dữ liệu',
      };
      document.getElementById('auto-history_state').textContent =
        historyLabels[status.history_state] || String(status.history_state || '-');
      document.getElementById('auto-history_attempt').textContent =
        `${status.history_attempt ?? 0}/4`;
      const enableButton = document.getElementById('autoEnable');
      const enableButtonState = {
        off: { label: 'Enable auto', action: 'enable', disabled: false },
        running: { label: 'Auto đang chạy', action: 'enable', disabled: true },
        paused: { label: 'Tiếp tục auto', action: 'resume', disabled: false },
        blocked: { label: 'Auto bị chặn', action: 'enable', disabled: true },
      }[status.mode];
      if (!enableButtonState) {
        throw new Error(`Trạng thái auto không hợp lệ: ${status.mode}`);
      }
      enableButton.textContent = enableButtonState.label;
      enableButton.disabled = enableButtonState.disabled || autoControlPending;
      autoEnableAction = enableButtonState.action;
      document.getElementById('autoPause').disabled =
        autoControlPending || status.mode === 'off' || status.mode === 'paused';
    }

    async function controlAuto(action) {
      if (autoControlPending) return;

      autoControlPending = true;
      autoControlRevision += 1;
      const enableButton = document.getElementById('autoEnable');
      const pauseButton = document.getElementById('autoPause');
      const error = document.getElementById('autoError');
      if (latestAutoStatus) {
        renderAutoStatus(latestAutoStatus);
      } else {
        enableButton.disabled = true;
        pauseButton.disabled = true;
      }
      error.textContent = '';
      try {
        const status = await paperRequest('/api/paper/auto/control', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ action }),
        });
        renderAutoStatus(status);
        document.getElementById('autoStatusError').textContent = '';
      } catch (requestError) {
        error.textContent = `Không thể cập nhật auto: ${requestError.message}`;
      } finally {
        autoControlPending = false;
        autoControlRevision += 1;
        if (latestAutoStatus) renderAutoStatus(latestAutoStatus);
      }
    }

    async function loadPaper() {
      const revision = paperSelectionRevision;
      if (paperLoadPromise) {
        const activeLoad = paperLoadPromise;
        const activeRevision = paperLoadRevision;
        const result = await activeLoad;
        if (revision !== paperSelectionRevision) return false;
        return activeRevision === paperSelectionRevision ? result : loadPaper();
      }

      paperLoadRevision = revision;
      const load = refreshPaper(revision);
      const trackedLoad = load.finally(() => {
        if (paperLoadPromise === trackedLoad) {
          paperLoadPromise = null;
          paperLoadRevision = null;
        }
      });
      paperLoadPromise = trackedLoad;
      return trackedLoad;
    }

    async function refreshPaper(revision) {
      try {
        const status = await paperRequest('/api/paper/status');
        if (revision !== paperSelectionRevision) return false;
        paperStatus = status;
        syncManualSlTp(false);
        const connection = document.getElementById('paperConnection');
        connection.textContent = status.connected ? 'MT5: đã kết nối' : 'MT5: mất kết nối';
        const age = status.quote_age_seconds;
        document.getElementById('paperQuoteAge').textContent =
          age === null || age === undefined ? 'Báo giá: chưa có' : `Báo giá: ${Number(age).toFixed(1)} giây`;
        document.getElementById('paperStatusMessage').textContent =
          status.recovery_error || status.symbol_error ||
          (status.recovery_complete ? 'Paper trading sẵn sàng khi báo giá còn mới.' : 'Đang phục hồi lịch sử MT5.');
        document.getElementById('paperPreview').disabled = !status.can_open;
        if (!status.can_open) clearPaperPreview();

        const errors = [];
        let symbols = cachedSymbols;
        if (!symbols) {
          try {
            symbols = await paperRequest('/api/paper/symbols');
            if (revision !== paperSelectionRevision) return false;
            cachedSymbols = symbols;
            renderPaperSymbols(symbols, status.selected_symbol);
          } catch (error) {
            if (revision !== paperSelectionRevision) return false;
            paperSymbolsReady = false;
            errors.push(`Không tải được danh sách symbol: ${error.message}`);
          }
        }
        paperSymbolsReady = Boolean(
          symbols && symbols.some(item => item.symbol === status.selected_symbol && item.supported)
        );
        const select = document.getElementById('paperSymbol');
        if (select && select.value !== status.selected_symbol && symbols?.some(s => s.symbol === status.selected_symbol)) {
          select.value = status.selected_symbol;
        }

        const autoStatusRevision = autoControlRevision;
        const [accountResult, positionsResult, historyResult, autoStatusResult] =
          await Promise.allSettled([
            paperRequest('/api/paper/account'),
            paperRequest('/api/paper/positions'),
            paperRequest('/api/paper/history'),
            paperRequest('/api/paper/auto/status'),
          ]);
        if (revision !== paperSelectionRevision) return false;
        if (accountResult.status === 'fulfilled') renderPaperAccount(accountResult.value);
        if (positionsResult.status === 'fulfilled') renderPaperPositions(positionsResult.value);
        if (historyResult.status === 'fulfilled') renderPaperHistory(historyResult.value);
        if (autoStatusResult.status === 'fulfilled') {
          if (
            autoStatusRevision === autoControlRevision &&
            !autoControlPending
          ) {
            renderAutoStatus(autoStatusResult.value);
            document.getElementById('autoStatusError').textContent = '';
          }
        } else if (
          autoStatusRevision === autoControlRevision &&
          !autoControlPending
        ) {
          document.getElementById('autoStatusError').textContent =
            `Không tải được trạng thái auto: ${autoStatusResult.reason.message}`;
        }
        updateHeaderFromRealtime();
        [accountResult, positionsResult, historyResult].forEach(result => {
          if (result.status === 'rejected') errors.push(result.reason.message);
        });
        document.getElementById('paperError').textContent = errors.join(' · ');
        return Boolean(paperStatus && paperSymbolsReady);
      } catch (error) {
        if (revision !== paperSelectionRevision) return false;
        paperSymbolsReady = false;
        document.getElementById('paperError').textContent = `Lỗi paper trading: ${error.message}`;
        return false;
      }
    }

    async function switchScreen(screen) {
      activeScreen = screen;
      document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.screen === screen);
      });
      document.querySelectorAll('.screen-panel').forEach(panel => {
        panel.classList.toggle('active', panel.dataset.screen === screen);
      });
      if (!sharedSymbolReady) return;
      if (screen === 'analysis') {
        if (snapshotLoadedRevision !== paperSelectionRevision || !snapshot) {
          await loadSnapshot();
        } else {
          if (!chart) initChart();
          buildTfSwitch(snapshot.timeframes);
        }
        const chartEl = document.getElementById('chart');
        if (chart && chartEl && chartEl.clientWidth > 0) {
          chart.applyOptions({ width: chartEl.clientWidth });
        }
      } else if (screen === 'pools') {
        if (snapshotLoadedRevision !== paperSelectionRevision || !snapshot) {
          await loadSnapshot();
        }
        if (poolsLoadedRevision !== paperSelectionRevision) {
          await loadPools(poolTf || activeTf || '9min');
        } else {
          renderPoolChart(poolTf || activeTf || '9min', latestPools);
        }
        const poolChartEl = document.getElementById('poolChart');
        if (poolChart && poolChartEl && poolChartEl.clientWidth > 0) {
          poolChart.applyOptions({ width: poolChartEl.clientWidth });
        }
      }
    }

    document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
      btn.addEventListener('click', () => {
        if (btn.dataset.screen) switchScreen(btn.dataset.screen);
      });
    });

    const refreshSnapshotBtn = document.getElementById('refreshSnapshotBtn');
    if (refreshSnapshotBtn) {
      refreshSnapshotBtn.addEventListener('click', () => {
        if (sharedSymbolReady) loadSnapshot();
      });
    }
    const refreshPoolsBtn = document.getElementById('refreshPoolsBtn');
    if (refreshPoolsBtn) {
      refreshPoolsBtn.addEventListener('click', async () => {
        if (!sharedSymbolReady) return;
        const originalText = refreshPoolsBtn.textContent;
        refreshPoolsBtn.disabled = true;
        refreshPoolsBtn.textContent = 'Đang tải...';
        try {
          await loadSnapshot();
          await loadPools(poolTf || activeTf || '9min');
        } finally {
          refreshPoolsBtn.disabled = false;
          refreshPoolsBtn.textContent = originalText;
        }
      });
    }

    document.getElementById('paperSymbol').addEventListener('change', async event => {
      const revision = ++paperSelectionRevision;
      sharedSymbolReady = false;
      manualSlEdited = false;
      manualTpEdited = false;
      clearPaperPreview();
      try {
        const result = await paperRequest('/api/paper/watch', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ symbol: event.target.value }),
        });
        if (revision !== paperSelectionRevision) return;
        const confirmedRevision = ++paperSelectionRevision;
        paperStatus = { ...(paperStatus || {}), selected_symbol: result.selected_symbol };
        event.target.value = result.selected_symbol;
        sharedSymbolReady = false;
        clearAnalysisView();
        const statusReady = await loadPaper();
        if (
          !statusReady ||
          confirmedRevision !== paperSelectionRevision ||
          paperStatus?.selected_symbol !== result.selected_symbol
        ) return;
        sharedSymbolReady = true;
        if (activeScreen === 'analysis') {
          await loadSnapshot();
        } else if (activeScreen === 'pools') {
          await loadSnapshot();
          await loadPools(poolTf || activeTf || '9min');
        }
      } catch (error) {
        if (revision !== paperSelectionRevision) return;
        document.getElementById('paperError').textContent = `Không chọn được symbol: ${error.message}`;
      }
    });

    document.getElementById('autoEnable').addEventListener(
      'click',
      () => controlAuto(autoEnableAction)
    );
    document.getElementById('autoPause').addEventListener(
      'click',
      () => controlAuto('pause')
    );
    document.getElementById('applyCustomTfBtn').addEventListener('click', async () => {
      const applyBtn = document.getElementById('applyCustomTfBtn');
      const trigger = document.getElementById('autoTriggerTf').value;
      const setup = document.getElementById('autoSetupTf').value;
      const macro = document.getElementById('autoMacroTf').value;
      const dispInput = document.getElementById('autoDisplacementMult');
      const dispVal = dispInput ? parseFloat(dispInput.value) : 0.5;
      const origText = applyBtn.textContent;
      applyBtn.textContent = 'Đang nạp nến & đồng bộ...';
      applyBtn.disabled = true;
      const errBox = document.getElementById('autoError');
      if (errBox) errBox.textContent = 'Đang tải nến và đồng bộ xu hướng cho bộ khung mới...';
      try {
        const status = await paperRequest('/api/paper/auto/timeframes', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            trigger_tf: trigger,
            setup_tf: setup,
            macro_tf: macro,
            displacement_mult: Number.isFinite(dispVal) && dispVal > 0 ? dispVal : 0.5,
          }),
        });
        renderAutoStatus(status);
        if (errBox) {
          errBox.textContent = `✓ Đã áp dụng thành công! Xu hướng chính: ${status.bias || '-'}`;
          setTimeout(() => {
            if (errBox && errBox.textContent.startsWith('✓')) errBox.textContent = '';
          }, 4000);
        }
        if (activeScreen === 'analysis') {
          loadSnapshot();
        }
      } catch (err) {
        if (errBox) errBox.textContent = `Không thể áp dụng cấu hình: ${err.message}`;
      } finally {
        applyBtn.textContent = origText;
        applyBtn.disabled = false;
      }
    });

    ['paperSide', 'paperVolume', 'paperStopLoss', 'paperTakeProfit'].forEach(id => {
      document.getElementById(id).addEventListener('input', clearPaperPreview);
      document.getElementById(id).addEventListener('change', clearPaperPreview);
    });
    document.getElementById('paperSide').addEventListener('change', () => {
      manualSlEdited = false;
      manualTpEdited = false;
      syncManualSlTp(true);
    });
    document.getElementById('paperStopLoss').addEventListener('input', event => {
      manualSlEdited = event.target.value.trim() !== '';
    });
    document.getElementById('paperTakeProfit').addEventListener('input', event => {
      manualTpEdited = event.target.value.trim() !== '';
    });

    document.getElementById('paperPreview').addEventListener('click', async () => {
      clearPaperPreview();
      try {
        const payload = paperPayload();
        const preview = await paperRequest('/api/paper/preview', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        if (preview.stop_loss) {
          document.getElementById('paperStopLoss').value = preview.stop_loss;
          payload.stop_loss = preview.stop_loss;
        }
        if (preview.take_profit) {
          document.getElementById('paperTakeProfit').value = preview.take_profit;
          payload.take_profit = preview.take_profit;
        }
        paperPreviewRequest = payload;
        document.getElementById('paperPreviewResult').textContent =
          `Giá vào ${preview.entry_price} · SL ${preview.stop_loss} · TP ${preview.take_profit} · Margin ước tính ${preview.margin_required} USD`;
        document.getElementById('paperOpen').disabled = !paperStatus?.can_open;
        document.getElementById('paperError').textContent = '';
      } catch (error) {
        document.getElementById('paperError').textContent = `Lệnh không hợp lệ: ${error.message}`;
      }
    });

    document.getElementById('paperOpen').addEventListener('click', async () => {
      if (!paperPreviewRequest || !paperStatus?.can_open) return;
      document.getElementById('paperOpen').disabled = true;
      try {
        await paperRequest('/api/paper/positions', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(paperPreviewRequest),
        });
        manualSlEdited = false;
        manualTpEdited = false;
        clearPaperPreview();
        await loadPaper();
        syncManualSlTp(true);
      } catch (error) {
        document.getElementById('paperError').textContent = `Không mở được paper trade: ${error.message}`;
      }
    });

    async function initializeDashboard() {
      const statusReady = await loadPaper();
      if (!statusReady) return;
      sharedSymbolReady = true;
      if (activeScreen === 'analysis') {
        await loadSnapshot();
      } else if (activeScreen === 'pools') {
        await loadSnapshot();
        await loadPools(poolTf || activeTf || '9min');
      }
    }

    initializeDashboard();
    setInterval(() => {
      if (sharedSymbolReady) loadPaper();
      else initializeDashboard();
    }, 2000);

  </script>
</body>
</html>
"""

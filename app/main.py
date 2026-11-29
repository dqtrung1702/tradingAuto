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
from .bridge_api import router as bridge_router
from .config import get_settings
from .market_data import MT5MarketDataService
from .notifier import periodic_notify
from .paper_api import PaperTradingService, router as paper_router
from .paper_store import PaperStore
from .plan_api import router as plan_router
from .smc_auto import SMCAutoEngine, SMCAutoManager

logger = logging.getLogger(__name__)


def _process_market_tick(
    trading_service: Any,
    auto_engine: SMCAutoEngine,
    quote: Any,
) -> None:
    try:
        trading_service.process_tick(quote)
    except Exception as exc:
        logger.exception("Trading service process_tick failed: %s", exc)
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
    application.state.paper_store = store
    application.state.market_data = market_data

    runtime_task: asyncio.Task[None] | None = None
    sync_task: asyncio.Task[None] | None = None
    htf_ohlcv_task: asyncio.Task[None] | None = None
    try:
        await market_data.start()

        trading_mode = getattr(settings, "trading_mode", "paper").strip().lower()
        if trading_mode == "live":
            from .live_trading import LiveMT5TradingService
            live_service = LiveMT5TradingService(market_data, settings, store)
            try:
                live_service.initialize()
                await live_service.recover()
                trading_service = live_service
                logger.warning("🚨 [TRADING MODE] CHẾ ĐỘ GIAO DỊCH THẬT (LIVE TRADING) ĐANG BẬT! Lệnh sẽ được gửi trực tiếp lên MT5 Exness!")
            except Exception as live_err:
                logger.error("Không thể khởi tạo Live Trading (%s) -> Chuyển về chế độ Paper Trading an toàn.", live_err)
                paper_service = PaperTradingService(store, market_data)
                await paper_service.recover()
                trading_service = paper_service
        else:
            paper_service = PaperTradingService(store, market_data)
            await paper_service.recover()
            trading_service = paper_service
            logger.info("ℹ️ [TRADING MODE] Chế độ Paper Trading (Mô phỏng an toàn).")

        application.state.paper_service = trading_service
        application.state.trading_service = trading_service
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol

        auto_engine = SMCAutoManager(
            store, market_data, settings, trading_service, active_symbols=["BTCUSDc", "XAUUSDc", "EURUSDc", "EURJPYc", "USDJPYc"]
        )
        auto_engine.initialize()
        auto_engine.schedule_history_warmup()
        application.state.smc_auto_engine = auto_engine

        def process_tick(quote: Any) -> None:
            _process_market_tick(trading_service, auto_engine, quote)

        runtime_task = asyncio.create_task(
            market_data.run(process_tick),
            name="paper-market-data",
        )

        async def sync_db_state_periodically() -> None:
            while True:
                try:
                    await asyncio.sleep(5)
                    if hasattr(auto_engine, "sync_from_db_if_changed"):
                        auto_engine.sync_from_db_if_changed()
                    if hasattr(trading_service, "sync_positions_with_mt5"):
                        await asyncio.to_thread(trading_service.sync_positions_with_mt5)
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.debug("Lỗi định kỳ sync cấu hình từ DB: %s", exc)

        sync_task = asyncio.create_task(
            sync_db_state_periodically(),
            name="smc-db-sync",
        )

        async def sync_htf_ohlcv_periodically() -> None:
            """Đồng bộ định kỳ nến HTF (1M, 1w, 1d, 4h, 1h) từ MT5 xuống data/ohlcv cho cả 5 mã,
            giúp script build_daily_liquidity_map.py luôn có dữ liệu D1/W1/M1 mới nhất kể cả khi chạy trong sandbox."""
            from .ohlcv_store import ParquetOHLCVStore

            await asyncio.sleep(3)
            ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
            tf_counts = {"1M": 14, "1w": 30, "1d": 75, "4h": 150, "1h": 420}
            while True:
                try:
                    feed_obj = getattr(market_data, "feed", None)
                    fetch_fn = getattr(feed_obj, "fetch_rates", None)
                    if callable(fetch_fn) and getattr(market_data, "connected", False):
                        def _sync_once() -> None:
                            for sym in auto_engine.active_symbols:
                                key = sym.strip().upper()
                                for tf, cnt in tf_counts.items():
                                    try:
                                        df_r = fetch_fn(sym, tf, count=cnt)
                                        if df_r is not None and not df_r.empty:
                                            ohlcv_store.save_frame(tf, key, df_r)
                                    except Exception:
                                        continue

                        await asyncio.to_thread(_sync_once)
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.debug("Lỗi định kỳ sync HTF OHLCV cho bản đồ thanh khoản: %s", exc)
                try:
                    await asyncio.sleep(900)  # Cập nhật mỗi 15 phút
                except asyncio.CancelledError:
                    break

        htf_ohlcv_task = asyncio.create_task(
            sync_htf_ohlcv_periodically(),
            name="htf-ohlcv-sync",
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
                if hasattr(trading_service, "mark_runtime_error"):
                    trading_service.mark_runtime_error(str(error))

        runtime_task.add_done_callback(report_runtime_failure)
        logger.info(
            "RadarTrading đã khởi động hoàn tất! Web server sẵn sàng tại http://%s:%s | Symbol hiển thị: %s | Active engines: %s",
            settings.web_host,
            settings.web_port,
            getattr(trading_service, "selected_symbol", "XAUUSDc"),
            ", ".join(auto_engine.active_symbols),
        )
        try:
            yield
        except asyncio.CancelledError:
            logger.info("Lifespan nhận tín hiệu dừng (reload/shutdown).")
    except Exception:
        logger.exception("FastAPI startup or runtime failed.")
        raise
    finally:
        tasks = [task for task in (runtime_task, sync_task, htf_ohlcv_task) if task is not None]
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
app.include_router(bridge_router)
app.include_router(plan_router)


def _selected_symbol() -> str:
    service = getattr(app.state, "trading_service", None) or getattr(app.state, "paper_service", None)
    if not isinstance(service, PaperTradingService) or not service.selected_symbol.strip():
        raise HTTPException(
            status_code=503,
            detail="Trading service chưa xác định được symbol đang chọn.",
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


_HERE = Path(__file__).resolve().parent
TEMPLATES_DIR = (_HERE / "templates") if (_HERE / "templates").is_dir() else (_HERE / "app" / "templates")
STATIC_DIR = (_HERE / "static") if (_HERE / "static").is_dir() else (_HERE / "app" / "static")

if STATIC_DIR.is_dir():
    from starlette.staticfiles import StaticFiles

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def load_index_html() -> str:
    """Ghép các file template HTML, CSS và JS thành trang hoàn chỉnh."""
    index_tpl = (TEMPLATES_DIR / "index.html").read_text(encoding="utf-8")
    trading_panel = (TEMPLATES_DIR / "trading_panel.html").read_text(encoding="utf-8")
    analysis_panel = (TEMPLATES_DIR / "analysis_panel.html").read_text(encoding="utf-8")
    pools_panel = (TEMPLATES_DIR / "pools_panel.html").read_text(encoding="utf-8")
    plan_panel_path = TEMPLATES_DIR / "plan_panel.html"
    plan_panel = plan_panel_path.read_text(encoding="utf-8") if plan_panel_path.exists() else ""
    styles_css = (STATIC_DIR / "css" / "styles.css").read_text(encoding="utf-8")
    app_js = (STATIC_DIR / "js" / "app.js").read_text(encoding="utf-8")

    return (
        index_tpl
        .replace("<!-- {{STYLES}} -->", f"<style>\n{styles_css}\n</style>")
        .replace("<!-- {{TRADING_PANEL}} -->", trading_panel)
        .replace("<!-- {{ANALYSIS_PANEL}} -->", analysis_panel)
        .replace("<!-- {{POOLS_PANEL}} -->", pools_panel)
        .replace("<!-- {{PLAN_PANEL}} -->", plan_panel)
        .replace("<!-- {{SCRIPTS}} -->", f"<script>\n{app_js}\n</script>")
    )


HTML_PAGE = load_index_html()


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(content=load_index_html())

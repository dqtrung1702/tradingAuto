from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import hmac
import json
from decimal import Decimal
import logging
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.encoders import jsonable_encoder

from .analyzer import snapshot_from_store, liquidity_pools
from .bridge_api import router as bridge_router
from .config import get_settings
from .configs import L2_PAPER_DB_PATH, L2_PAPER_INITIAL_BALANCE, L2_PAPER_MODE
from .market_data import MT5MarketDataService
from .paper_api import PaperTradingService, router as paper_router
from .paper_store import PaperStore
from .plan_api import router as plan_router
from .smc_auto import SMCAutoEngine, SMCAutoManager

logger = logging.getLogger(__name__)


def _process_market_tick(
    trading_service: Any,
    auto_engine: SMCAutoEngine,
    quote: Any,
    l2_paper_service: Any = None,
    l2_paper_services: dict[str, Any] | None = None,
    experimental_flows: Any = None,
) -> None:
    try:
        trading_service.process_tick(quote)
    except Exception as exc:
        logger.exception("Trading service process_tick failed: %s", exc)
    target_l2_svc = (
        l2_paper_services.get(str(getattr(quote, "symbol", "")).strip().casefold())
        if l2_paper_services
        else l2_paper_service
    )
    if target_l2_svc is not None:
        try:
            target_l2_svc.process_tick(quote)
        except Exception as exc:
            logger.debug("L2 Paper service process_tick failed: %s", exc)
    if experimental_flows is not None:
        try:
            experimental_flows.process_tick(quote)
        except Exception as exc:
            logger.debug("Experimental flows process_tick failed: %s", exc)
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
  <rect width='64' height='64' rx='8' fill='#16100d' stroke='#d4a853' stroke-width='3'/>
  <rect x='10' y='10' width='44' height='44' rx='4' fill='#9c3326' fill-opacity='0.28' stroke='#e05a47' stroke-width='2'/>
  <text x='32' y='43' text-anchor='middle' font-family='Georgia, serif' font-size='30' font-weight='bold' fill='#f0e6d2'>印</text>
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
                logger.error("Không thể khởi tạo Live Trading (%s) -> Chuyển về chế độ Paper Trading an toàn (degraded_paper).", live_err)
                # Thống nhất chế độ hiệu lực: mọi nơi đọc settings.trading_mode (flows, L2, API) đều thấy 'paper', không nhầm là live.
                settings.trading_mode = "paper"
                application.state.effective_trading_mode = "degraded_paper"
                paper_service = PaperTradingService(store, market_data)
                await paper_service.recover()
                trading_service = paper_service
            else:
                application.state.effective_trading_mode = "live"
        else:
            application.state.effective_trading_mode = "paper"
            paper_service = PaperTradingService(store, market_data)
            await paper_service.recover()
            trading_service = paper_service
            logger.info("ℹ️ [TRADING MODE] Chế độ Paper Trading (Mô phỏng an toàn).")

        application.state.paper_service = trading_service
        application.state.trading_service = trading_service
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol

        l2_paper_store: PaperStore | None = None
        l2_paper_service: PaperTradingService | None = None
        l2_stores_by_symbol: dict[str, PaperStore] = {}
        l2_services_by_symbol: dict[str, PaperTradingService] = {}
        l2_db_paths_by_symbol: dict[str, str] = {}
        active_syms = ["BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc"]
        if L2_PAPER_MODE:
            saved_sym = settings.symbol
            for sym in active_syms:
                sym_db = f"data/l2_{sym.lower()}_paper_trading.sqlite3"
                sym_store = PaperStore(Path(sym_db))
                sym_store.initialize(
                    initial_balance=Decimal(str(L2_PAPER_INITIAL_BALANCE)),
                    leverage=500,
                )
                iso_lbl = f"B2_{sym.upper()}" if "BTC" in sym.upper() else f"L2_{sym.upper()}"
                sym_svc = PaperTradingService(
                    sym_store, market_data, isolated_paper_label=iso_lbl
                )
                await sym_svc.recover()
                l2_stores_by_symbol[sym.casefold()] = sym_store
                l2_services_by_symbol[sym.casefold()] = sym_svc
                l2_db_paths_by_symbol[sym.casefold()] = sym_db
            l2_paper_store = l2_stores_by_symbol.get("xauusdc")
            l2_paper_service = l2_services_by_symbol.get("xauusdc")
            settings.symbol = saved_sym
            if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
                settings.symbol = trading_service.selected_symbol
            if hasattr(market_data, "set_watchlist"):
                market_data.set_watchlist(active_syms)
            logger.info(
                "🧪 [L2 PAPER] Đã khởi tạo 5 tài khoản Paper độc lập theo từng mã (vốn %s USC/mã).",
                L2_PAPER_INITIAL_BALANCE,
            )
        application.state.l2_paper_store = l2_paper_store
        application.state.l2_paper_service = l2_paper_service
        application.state.l2_stores_by_symbol = l2_stores_by_symbol
        application.state.l2_services_by_symbol = l2_services_by_symbol
        application.state.l2_db_paths_by_symbol = l2_db_paths_by_symbol

        from .experimental_flows import ExperimentalFlowManager
        exp_live_exec = trading_service if getattr(settings, "trading_mode", "paper") == "live" else None
        experimental_flows = ExperimentalFlowManager(market_data, settings, live_executor=exp_live_exec)
        await experimental_flows.recover_all()
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol
        if hasattr(market_data, "set_watchlist"):
            market_data.set_watchlist(active_syms)
        application.state.experimental_flows = experimental_flows

        auto_engine = SMCAutoManager(
            store,
            market_data,
            settings,
            trading_service,
            active_symbols=active_syms,
            l2_executor=l2_paper_service,
            l2_store=l2_paper_store,
            l2_executors_by_symbol=l2_services_by_symbol,
            l2_stores_by_symbol=l2_stores_by_symbol,
            experimental_flows=experimental_flows,
        )
        auto_engine.initialize()
        auto_engine.schedule_history_warmup()
        application.state.smc_auto_engine = auto_engine

        def _process_tick_batch(quotes: list[Any]) -> None:
            for q in quotes:
                _process_market_tick(
                    trading_service,
                    auto_engine,
                    q,
                    l2_paper_service=l2_paper_service,
                    l2_paper_services=l2_services_by_symbol,
                    experimental_flows=experimental_flows,
                )

        async def process_tick(quote: Any) -> None:
            await asyncio.to_thread(
                _process_market_tick,
                trading_service,
                auto_engine,
                quote,
                l2_paper_service=l2_paper_service,
                l2_paper_services=l2_services_by_symbol,
                experimental_flows=experimental_flows,
            )

        process_tick._batch_sync = _process_tick_batch  # type: ignore[attr-defined]

        runtime_task = asyncio.create_task(
            market_data.run(process_tick),
            name="paper-market-data",
        )

        async def sync_db_state_periodically() -> None:
            while True:
                try:
                    await asyncio.sleep(5)
                    if hasattr(auto_engine, "sync_from_db_if_changed"):
                        await asyncio.to_thread(auto_engine.sync_from_db_if_changed)
                    if hasattr(experimental_flows, "sync_from_disk_if_changed"):
                        await asyncio.to_thread(experimental_flows.sync_from_disk_if_changed)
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
                                            ohlcv_store.merge_frame(tf, key, df_r)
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
        await market_data.stop()
        tasks = [task for task in (runtime_task, sync_task, htf_ohlcv_task) if task is not None]
        auto_engine = getattr(application.state, "smc_auto_engine", None)
        if auto_engine is not None:
            tasks.extend(auto_engine._history_tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="RadarTrading", version="1.0.0", lifespan=lifespan)
app.include_router(paper_router)
app.include_router(bridge_router)
app.include_router(plan_router)


_MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost", "testclient"}


@app.middleware("http")
async def require_key_for_remote_mutations(request: Request, call_next: Any) -> Any:
    """Chặn API thay đổi trạng thái (mở/đóng lệnh, đổi tham số, bypass daily-loss, sửa plan...) khi gọi từ IP không phải loopback
    trừ khi kèm header `X-Radar-Key` khớp `API_KEY`. Bridge API (`/api/bridge`) có cơ chế riêng (`X-Bridge-Key`)."""
    path = request.url.path
    if request.method in _MUTATING_METHODS and path.startswith("/api/") and not path.startswith("/api/bridge"):
        client_host = (request.client.host if request.client else "") or ""
        if client_host.strip().lower() not in _LOOPBACK_HOSTS:
            configured = (getattr(get_settings(), "api_key", None) or "").strip()
            provided = (request.headers.get("X-Radar-Key") or "").strip()
            if not configured or not provided or not hmac.compare_digest(provided, configured):
                logger.warning("Chặn API thay đổi trạng thái từ xa: %s %s (client=%s)", request.method, path, client_host)
                return JSONResponse(
                    status_code=403,
                    content={"detail": "API thay đổi trạng thái từ xa yêu cầu cấu hình API_KEY và header X-Radar-Key hợp lệ."},
                )
    return await call_next(request)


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


def _snapshot_dict_from_store(settings: Any, symbol: str) -> dict[str, Any] | None:
    snap = snapshot_from_store(settings, symbol=symbol)
    if snap is None:
        return None
    return _to_dict(snap)


@app.get("/api/snapshot")
async def api_snapshot() -> Any:
    settings = get_settings()
    symbol = _selected_symbol()
    import time

    t0 = time.perf_counter()
    try:
        snap_dict = await asyncio.to_thread(_snapshot_dict_from_store, settings, symbol)
    except Exception as exc:  # pragma: no cover - runtime guard
        logger.exception("Snapshot error: %s", exc)
        raise HTTPException(status_code=500, detail="Lỗi xử lý snapshot, xem log server.")
    if snap_dict is None:
        raise HTTPException(
            status_code=404,
            detail=f"Không có dữ liệu tick cho symbol {symbol}.",
        )
    elapsed = time.perf_counter() - t0
    logger.info("api_snapshot success | elapsed=%.3fs", elapsed)
    return snap_dict


@app.get("/favicon.ico")
async def favicon() -> Response:
    return Response(content=FAVICON_SVG, media_type="image/svg+xml")


@app.get("/api/l2-paper/status")
async def api_l2_paper_status(symbol: str | None = None) -> Any:
    target_sym = (symbol or _selected_symbol() or "XAUUSDc").strip()
    sym_key = target_sym.casefold()
    auto_mgr = getattr(app.state, "smc_auto_engine", None) or getattr(app.state, "auto_manager", None)
    eng = auto_mgr.get_engine(target_sym) if auto_mgr is not None and hasattr(auto_mgr, "get_engine") else None
    use_live = bool(
        eng is not None
        and getattr(eng, "_l2_live_mode", False)
        and getattr(app.state, "trading_service", None) is not None
        and getattr(get_settings(), "trading_mode", "paper").strip().lower() == "live"
    )
    if use_live:
        live_svc = app.state.trading_service
        live_store = getattr(live_svc, "store", None)
        summary = live_svc.account_summary()
        all_open = live_svc.open_positions() if hasattr(live_svc, "open_positions") else []
        all_hist = live_store.get_history(limit=120) if live_store is not None else []
        origins_map = (
            live_store.get_position_origins_bulk(
                [str(p.get("position_id", "")) for p in all_open]
                + [t.position.position_id for t in all_hist]
            )
            if live_store is not None and hasattr(live_store, "get_position_origins_bulk")
            else {}
        )
        expected_l2_origins = ("auto_b2", "auto_l2") if "btc" in sym_key else ("auto_l2",)
        open_pos = [
            p for p in all_open
            if str(p.get("symbol", "")).strip().casefold() == sym_key
            and (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) in expected_l2_origins
        ]
        history = [
            t for t in all_hist
            if t.position.symbol.strip().casefold() == sym_key
            and origins_map.get(t.position.position_id) in expected_l2_origins
        ]
        wins = sum(1 for t in history if t.realized_pnl > 0)
        losses = sum(1 for t in history if t.realized_pnl < 0)
        total_pnl = sum((t.realized_pnl for t in history), Decimal("0"))
        return _to_dict({
            "enabled": True,
            "live_mode": True,
            "symbol": target_sym,
            "db_path": getattr(get_settings(), "paper_db_path", "data/paper_trading.sqlite3"),
            "balance": summary.balance,
            "equity": summary.equity,
            "margin_used": summary.margin_used,
            "margin_available": summary.margin_available,
            "leverage": summary.leverage,
            "open_positions": open_pos,
            "closed_count": len(history),
            "wins": wins,
            "losses": losses,
            "realized_pnl": total_pnl,
            "recent_trades": history[:20],
        })

    svcs = getattr(app.state, "l2_services_by_symbol", {}) or {}
    stores = getattr(app.state, "l2_stores_by_symbol", {}) or {}
    db_paths = getattr(app.state, "l2_db_paths_by_symbol", {}) or {}
    l2_svc = svcs.get(sym_key) or getattr(app.state, "l2_paper_service", None)
    l2_store = stores.get(sym_key) or getattr(app.state, "l2_paper_store", None)
    if l2_svc is None or l2_store is None:
        return {"enabled": False, "mode": "disabled"}
    summary = l2_svc.account_summary()
    open_pos = l2_svc.open_positions() if hasattr(l2_svc, "open_positions") else l2_store.get_open_positions()
    history = l2_store.get_history(limit=50)
    wins = sum(1 for t in history if t.realized_pnl > 0)
    losses = sum(1 for t in history if t.realized_pnl < 0)
    total_pnl = sum((t.realized_pnl for t in history), Decimal("0"))
    return _to_dict({
        "enabled": True,
        "live_mode": False,
        "symbol": target_sym,
        "db_path": db_paths.get(sym_key, L2_PAPER_DB_PATH),
        "balance": summary.balance,
        "equity": summary.equity,
        "margin_used": summary.margin_used,
        "margin_available": summary.margin_available,
        "leverage": summary.leverage,
        "open_positions": open_pos,
        "closed_count": len(history),
        "wins": wins,
        "losses": losses,
        "realized_pnl": total_pnl,
        "recent_trades": history[:20],
    })


@app.post("/api/l2-paper/positions/{position_id}/close")
async def api_l2_paper_close_position(position_id: str, symbol: str | None = None) -> Any:
    target_sym = (symbol or _selected_symbol() or "XAUUSDc").strip()
    sym_key = target_sym.casefold()
    auto_mgr = getattr(app.state, "smc_auto_engine", None) or getattr(app.state, "auto_manager", None)
    eng = auto_mgr.get_engine(target_sym) if auto_mgr is not None and hasattr(auto_mgr, "get_engine") else None
    if (
        eng is not None
        and getattr(eng, "_l2_live_mode", False)
        and getattr(app.state, "trading_service", None) is not None
        and getattr(get_settings(), "trading_mode", "paper").strip().lower() == "live"
    ):
        try:
            trade = app.state.trading_service.close_position(position_id)
            return _to_dict({"status": "closed", "trade": trade})
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    svcs = getattr(app.state, "l2_services_by_symbol", {}) or {}
    l2_svc = svcs.get(sym_key) or getattr(app.state, "l2_paper_service", None)
    if l2_svc is None:
        raise HTTPException(status_code=404, detail="L2 service chưa được kích hoạt.")
    try:
        trade = l2_svc.close_position(position_id)
        return _to_dict({"status": "closed", "trade": trade})
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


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
    luong2_path = TEMPLATES_DIR / "luong2_panel.html"
    luong2_panel = luong2_path.read_text(encoding="utf-8") if luong2_path.exists() else ""
    exp_path = TEMPLATES_DIR / "experimental_panel.html"
    exp_panel = exp_path.read_text(encoding="utf-8") if exp_path.exists() else ""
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
        .replace("<!-- {{LUONG2_PANEL}} -->", luong2_panel)
        .replace("<!-- {{EXPERIMENTAL_PANEL}} -->", exp_panel)
        .replace("<!-- {{ANALYSIS_PANEL}} -->", analysis_panel)
        .replace("<!-- {{POOLS_PANEL}} -->", pools_panel)
        .replace("<!-- {{PLAN_PANEL}} -->", plan_panel)
        .replace("<!-- {{SCRIPTS}} -->", f"<script>\n{app_js}\n</script>")
    )


def load_xau_dashboard_html() -> str:
    tpl = (TEMPLATES_DIR / "xau_dashboard.html").read_text(encoding="utf-8")
    xau_js = (STATIC_DIR / "js" / "xau_app.js").read_text(encoding="utf-8")
    return tpl.replace("<!-- {{SCRIPTS}} -->", f"<script>\n{xau_js}\n</script>")


HTML_PAGE = load_index_html()


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(content=load_xau_dashboard_html())


@app.get("/classic", response_class=HTMLResponse)
async def classic_index() -> HTMLResponse:
    return HTMLResponse(content=load_index_html())

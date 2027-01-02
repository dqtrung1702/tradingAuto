from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hmac
import html
import json
import logging
import math
import os
from pathlib import Path
import sys
from typing import Any, AsyncIterator
from zoneinfo import ZoneInfo

import pandas as pd
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.encoders import jsonable_encoder

from .analyzer import snapshot_from_store, liquidity_pools
from .bridge_api import router as bridge_router
from .config import get_settings
from .configs import (
    FLOW_PAPER_INITIAL_BALANCE,
    LIVE_SYMBOLS,
    core_slot_flow_id,
    core_slot_matching_origins,
    core_slot_paper_db_relpath,
    get_symbol_profile,
)
from .execution_mode import collect_runtime_flow_modes, summarize_flow_modes
from .live_trading import LiveMT5TradingService
from .market_data import MT5MarketDataService
from .paper_api import (
    ExperimentalFlowConfigRequest,
    PaperTradingService,
    TradingUnavailableError,
    _trade_data,
    router as paper_router,
)
from .paper_store import PaperStore
from .plan_api import router as plan_router
from .smc_auto import SMCAutoEngine, SMCAutoManager

logger = logging.getLogger(__name__)
_TICK_ERR_WARN_MONO: dict[str, float] = {}
_TICK_ERR_WARN_INTERVAL_S = 300.0


def _log_tick_error_throttled(key: str, label: str, exc: Exception) -> None:
    import time as _time

    now_m = _time.monotonic()
    last_m = _TICK_ERR_WARN_MONO.get(key, -1e9)
    if (now_m - last_m) >= _TICK_ERR_WARN_INTERVAL_S:
        _TICK_ERR_WARN_MONO[key] = now_m
        logger.warning("[TICK ERROR] %s: %s: %s", label, type(exc).__name__, exc)


def _process_market_tick(
    trading_service: Any,
    auto_engine: SMCAutoEngine,
    quote: Any,
    l1_paper_services: dict[str, Any] | None = None,
    l2_paper_service: Any = None,
    l2_paper_services: dict[str, Any] | None = None,
    experimental_flows: Any = None,
    boss_flow: Any = None,
) -> None:
    seen_service_ids: set[int] = set()
    try:
        seen_service_ids.add(id(trading_service))
        trading_service.process_tick(quote)
    except Exception as exc:
        logger.exception("Trading service process_tick failed: %s", exc)
    sym_cf = str(getattr(quote, "symbol", "")).strip().casefold()
    target_l1_svc = l1_paper_services.get(sym_cf) if l1_paper_services else None
    if target_l1_svc is not None and id(target_l1_svc) not in seen_service_ids:
        seen_service_ids.add(id(target_l1_svc))
        try:
            target_l1_svc.process_tick(quote)
        except Exception as exc:
            _log_tick_error_throttled(f"l1_paper_{sym_cf}", f"L1 Paper ({sym_cf}) process_tick", exc)
    target_l2_svc = (
        l2_paper_services.get(sym_cf)
        if l2_paper_services
        else l2_paper_service
    )
    if target_l2_svc is not None and id(target_l2_svc) not in seen_service_ids:
        seen_service_ids.add(id(target_l2_svc))
        try:
            target_l2_svc.process_tick(quote)
        except Exception as exc:
            _log_tick_error_throttled(f"l2_paper_{sym_cf}", f"L2 Paper ({sym_cf}) process_tick", exc)
    if experimental_flows is not None:
        try:
            try:
                experimental_flows.process_tick(quote, seen_service_ids=seen_service_ids)
            except TypeError:
                experimental_flows.process_tick(quote)
        except Exception as exc:
            _log_tick_error_throttled("exp_flows", "Experimental flows process_tick", exc)
    if boss_flow is not None:
        try:
            boss_flow.process_tick(quote)
        except Exception as exc:
            _log_tick_error_throttled("boss_flow", "Boss flow process_tick", exc)
    try:
        auto_engine.process_tick(quote)
    except Exception as exc:
        auto_engine._entry_block_reason = f"Auto engine error: {exc}"
        logger.exception("SMC auto tick processing failed: %s", exc)


def _is_test_runtime(
    argv: list[str] | tuple[str, ...] | None = None,
    modules: Any = None,
    environ: Any = None,
) -> bool:
    env = os.environ if environ is None else environ
    mods = sys.modules if modules is None else modules
    eff_argv = sys.argv if argv is None else argv

    flag = str(env.get("RADAR_DISABLE_FILE_LOG", "")).strip().lower()
    if flag in {"1", "true", "yes", "on"}:
        return True
    if flag in {"0", "false", "no", "off"}:
        return False
    if env.get("PYTEST_CURRENT_TEST"):
        return True
    if "unittest" in mods or "pytest" in mods:
        return True
    for arg in eff_argv[:2]:
        normalized_arg = str(arg).replace("\\", "/")
        arg_path = Path(normalized_arg)
        parts = tuple(p.lower() for p in arg_path.parts)
        name = arg_path.name.lower()
        lowered_arg = normalized_arg.lower()
        if "unittest" in parts or "pytest" in parts or name.startswith("test_") or "/unittest/" in lowered_arg:
            return True
    return False


def _setup_logging(
    log_file: str | None = None,
    *,
    root_logger: logging.Logger | None = None,
    is_test: bool | None = None,
) -> None:
    default_prod_log = "logs/app.log"
    env_file = os.environ.get("RADAR_APP_LOG_FILE", "").strip() or None
    explicit_file = log_file if log_file is not None else env_file
    test_mode = _is_test_runtime() if is_test is None else bool(is_test)
    target_log_file = explicit_file if explicit_file is not None else (None if test_mode else default_prod_log)

    root = root_logger if root_logger is not None else logging.getLogger()
    root.setLevel(logging.INFO)

    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    if target_log_file is None:
        default_abs = os.path.abspath(default_prod_log)
        for h in list(root.handlers):
            if isinstance(h, logging.FileHandler) and os.path.abspath(getattr(h, "baseFilename", "")) == default_abs:
                root.removeHandler(h)
                try:
                    h.close()
                except Exception:
                    pass
    else:
        target_abs = os.path.abspath(target_log_file)
        log_dir = os.path.dirname(target_abs)
        if log_dir:
            try:
                os.makedirs(log_dir, exist_ok=True)
            except Exception:
                pass
        has_file = any(
            isinstance(h, logging.FileHandler)
            and os.path.abspath(getattr(h, "baseFilename", "")) == target_abs
            for h in root.handlers
        )
        if not has_file:
            try:
                fh = logging.FileHandler(target_log_file, encoding="utf-8")
                fh.setLevel(logging.INFO)
                fh.setFormatter(formatter)
                root.addHandler(fh)
            except Exception:
                pass

    has_stream = any(
        isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        for h in root.handlers
    )
    if not has_stream:
        sh = logging.StreamHandler()
        sh.setLevel(logging.INFO)
        sh.setFormatter(formatter)
        root.addHandler(sh)
    else:
        for h in root.handlers:
            h.setLevel(logging.INFO)


def _run_htf_ohlcv_sync_cycle(
    *,
    now_dt: datetime,
    syms_to_sync: tuple[str, ...],
    tf_secs: dict[str, int],
    ohlcv_store: Any,
    fetch_fn: Any,
    market_data: Any,
    is_live_mt5: bool,
    is_prod_map_target: bool,
    last_rebuilt_hour_epoch: int | None,
    last_heartbeat_hour_epoch: int | None,
    get_plan_profile_fn: Any,
    rebuild_plan_fn: Any,
    load_map_fn: Any = None,
    clock_fn: Any = None,
) -> tuple[int | None, int | None]:
    import time as _time

    t0_mono = _time.monotonic()
    now_utc = pd.Timestamp(now_dt)
    synced_syms = 0
    for sym in syms_to_sync:
        key = sym.strip().upper()
        req_tfs = get_plan_profile_fn(sym).required_tf_counts()
        sym_ok = False
        for tf, cnt in req_tfs.items():
            sec = tf_secs.get(tf)
            if not sec:
                continue
            try:
                eff_cnt = cnt
                last_dt = ohlcv_store.latest_datetime(tf, key)
                if last_dt is not None:
                    last_utc = pd.to_datetime(last_dt, utc=True)
                    gap_s = max(0.0, float((now_utc - last_utc).total_seconds()))
                    miss = int(gap_s // sec) + 10
                    eff_cnt = max(cnt, min(5_000, miss))
                df_r = fetch_fn(sym, tf, count=eff_cnt)
                if df_r is not None and not df_r.empty:
                    ohlcv_store.merge_frame(tf, key, df_r)
                    sym_ok = True
            except Exception:
                continue
        if sym_ok:
            synced_syms += 1

    post_sync_dt = (
        clock_fn()
        if callable(clock_fn)
        else (now_dt + timedelta(seconds=max(0.0, _time.monotonic() - t0_mono)))
    )
    cur_hour_epoch = int(post_sync_dt.timestamp()) // 3600
    map_state = "skipped"
    new_rebuilt_epoch = last_rebuilt_hour_epoch
    if is_live_mt5 and is_prod_map_target and last_rebuilt_hour_epoch != cur_hour_epoch:
        is_major_session_boundary = post_sync_dt.hour in (0, 7, 12, 21) and post_sync_dt.minute < 10
        notify_src = "Tự động chốt Phiên (Runtime 1H)" if is_major_session_boundary else None
        prev_upd = None
        if callable(load_map_fn):
            try:
                prev_upd = (load_map_fn() or {}).get("updated_at")
            except Exception:
                prev_upd = None
        rebuilt = rebuild_plan_fn(
            market_data,
            notify_source=notify_src,
            archive_source="runtime_1h_barclose",
            as_of_utc=post_sync_dt,
            refresh_calendar=True,
            skip_if_unchanged=True,
        )
        cur_upd = rebuilt.get("updated_at") if isinstance(rebuilt, dict) else None
        map_state = "updated" if (cur_upd and cur_upd != prev_upd) else "unchanged"
        new_rebuilt_epoch = cur_hour_epoch

    new_heartbeat_epoch = last_heartbeat_hour_epoch
    if last_heartbeat_hour_epoch != cur_hour_epoch:
        logger.info(
            "💓 [HEARTBEAT 1H] Đồng bộ OHLCV HTF hoàn tất (%s/%s mã, khung %s UTC, map_plan=%s).",
            synced_syms,
            len(syms_to_sync),
            post_sync_dt.strftime("%Y-%m-%d %H:00"),
            map_state,
        )
        new_heartbeat_epoch = cur_hour_epoch

    return new_rebuilt_epoch, new_heartbeat_epoch


_setup_logging()

FAVICON_SVG = """<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'>
  <rect width='64' height='64' rx='8' fill='#0b1021' stroke='#c93352' stroke-width='3'/>
  <rect x='10' y='10' width='44' height='44' rx='4' fill='#8b1a32' fill-opacity='0.42' stroke='#e05270' stroke-width='2'/>
  <text x='32' y='43' text-anchor='middle' font-family='Georgia, serif' font-size='30' font-weight='bold' fill='#f5cbd6'>印</text>
</svg>"""

def _set_windows_system_awake(keep_awake: bool) -> None:
    if os.name != "nt":
        return
    try:
        import ctypes

        es_continuous = 0x80000000
        es_system_required = 0x00000001
        flags = (es_continuous | es_system_required) if keep_awake else es_continuous
        ctypes.windll.kernel32.SetThreadExecutionState(flags)
    except Exception:
        pass


def sync_all_paper_balances_to_live(application: FastAPI) -> dict[str, Any]:
    live_service = getattr(application.state, "live_service", None)
    if live_service is None or not hasattr(live_service, "live_account_snapshot"):
        return {
            "ok": False,
            "error": "live_service_unavailable",
            "balance": None,
            "currency": None,
            "synced_count": 0,
            "synced_dbs": [],
            "errors": {},
        }
    snap = live_service.live_account_snapshot()
    if not snap or not snap.get("ok") or snap.get("balance") is None:
        return {
            "ok": False,
            "error": (snap or {}).get("error") or "live_account_unavailable",
            "balance": None,
            "currency": (snap or {}).get("currency"),
            "synced_count": 0,
            "synced_dbs": [],
            "errors": {},
        }
    try:
        live_balance = Decimal(str(snap["balance"]))
    except (InvalidOperation, ValueError, TypeError):
        return {
            "ok": False,
            "error": "invalid_live_balance",
            "balance": None,
            "currency": snap.get("currency"),
            "synced_count": 0,
            "synced_dbs": [],
            "errors": {},
        }
    if not live_balance.is_finite() or live_balance <= Decimal("0"):
        return {
            "ok": False,
            "error": "non_positive_live_balance",
            "balance": float(live_balance) if live_balance.is_finite() else None,
            "currency": snap.get("currency"),
            "synced_count": 0,
            "synced_dbs": [],
            "errors": {},
        }

    baseline_date = datetime.now(timezone.utc).astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
    live_currency = str(snap.get("currency") or "USD").strip().upper() or "USD"
    stores: list[tuple[str, PaperStore]] = []
    services: list[Any] = []
    for key in ("l1_stores_by_symbol", "l2_stores_by_symbol"):
        mapping = getattr(application.state, key, None)
        if isinstance(mapping, dict):
            for sym_key, st in mapping.items():
                if st is not None:
                    stores.append((f"{key}:{sym_key}", st))
    for key in ("l1_services_by_symbol", "l2_services_by_symbol"):
        mapping = getattr(application.state, key, None)
        if isinstance(mapping, dict):
            for svc in mapping.values():
                if svc is not None:
                    services.append(svc)

    boss_flow = getattr(application.state, "boss_flow", None)
    if boss_flow is not None:
        if getattr(boss_flow, "store", None) is not None:
            stores.append(("BOSS", boss_flow.store))
        if getattr(boss_flow, "service", None) is not None:
            services.append(boss_flow.service)

    exp_flows = getattr(application.state, "experimental_flows", None)
    if exp_flows is not None and hasattr(exp_flows, "runners"):
        for fid, runner in exp_flows.runners.items():
            st = getattr(runner, "store", None)
            if st is not None:
                stores.append((str(fid), st))
            svc = getattr(runner, "service", None)
            if svc is not None:
                services.append(svc)

    for svc in services:
        if hasattr(svc, "account_currency"):
            svc.account_currency = live_currency

    seen_paths: set[str] = set()
    synced_dbs: list[str] = []
    errors: dict[str, str] = {}
    for label, st in stores:
        raw_path = getattr(st, "db_path", None)
        if raw_path is not None:
            norm_path = str(Path(raw_path).resolve())
            if norm_path in seen_paths:
                continue
            seen_paths.add(norm_path)
            db_label = f"{label}:{Path(raw_path).name}"
        else:
            db_label = label
        try:
            try:
                st.reset_balance_and_baseline(
                    new_balance=live_balance,
                    baseline_date=baseline_date,
                    currency=live_currency,
                )
            except TypeError:
                st.reset_balance_and_baseline(
                    new_balance=live_balance,
                    baseline_date=baseline_date,
                )
            synced_dbs.append(db_label)
        except Exception as exc:
            errors[db_label] = str(exc)

    return {
        "ok": True,
        "error": None,
        "balance": float(live_balance),
        "currency": snap.get("currency"),
        "baseline_date": baseline_date,
        "synced_count": len(synced_dbs),
        "synced_dbs": synced_dbs,
        "errors": errors,
    }


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    _set_windows_system_awake(True)
    settings = get_settings()
    store = PaperStore(Path(settings.paper_db_path))
    store.initialize()
    from .effective_config import resolve_effective_config_snapshot

    effective_config_snapshot = resolve_effective_config_snapshot(db_path=store.db_path)
    market_data = MT5MarketDataService(settings)
    application.state.paper_store = store
    application.state.effective_config_snapshot = effective_config_snapshot
    application.state.market_data = market_data

    runtime_task: asyncio.Task[None] | None = None
    sync_task: asyncio.Task[None] | None = None
    htf_ohlcv_task: asyncio.Task[None] | None = None
    daily_audit_task: asyncio.Task[None] | None = None
    monthly_audit_task: asyncio.Task[None] | None = None
    cftc_cot_task: asyncio.Task[None] | None = None
    mmap_cleanup_task: asyncio.Task[None] | None = None
    try:
        await market_data.start()

        live_service = LiveMT5TradingService(
            market_data,
            settings,
            store,
            effective_config_snapshot=effective_config_snapshot,
        )
        live_ready, live_blocked_reason = live_service.ensure_ready()
        await live_service.recover()
        trading_service = live_service
        if live_ready:
            logger.info("🚀 [LIVE MT5] Dịch vụ Live MT5 sẵn sàng cho mọi luồng bật chế độ LIVE!")
        else:
            logger.warning(
                "ℹ️ [LIVE MT5] MT5 chưa kết nối/đăng nhập (%s): các luồng Paper cô lập vẫn chạy bình thường; "
                "luồng yêu cầu LIVE sẽ BLOCKED cho tới khi MT5 sẵn sàng.",
                live_blocked_reason,
            )
        application.state.live_ready = live_ready
        application.state.live_blocked_reason = live_blocked_reason
        application.state.live_service = live_service
        application.state.effective_trading_mode = "per_flow"

        application.state.paper_service = trading_service
        application.state.trading_service = trading_service
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol

        active_syms = list(LIVE_SYMBOLS)
        saved_sym = settings.symbol
        shared_paper_registry: dict[str, tuple[PaperStore, PaperTradingService]] = {}

        async def _init_slot_paper(
            slot_num: int,
        ) -> tuple[dict[str, PaperStore], dict[str, PaperTradingService], dict[str, str]]:
            stores: dict[str, PaperStore] = {}
            svcs: dict[str, PaperTradingService] = {}
            paths: dict[str, str] = {}
            for sym in active_syms:
                prof_slot = get_symbol_profile(sym)
                if slot_num == 2 and prof_slot is not None and not prof_slot.enable_luong_2:
                    continue
                if slot_num == 1 and prof_slot is not None and not prof_slot.enable_luong_1:
                    continue
                sym_db = core_slot_paper_db_relpath(sym, slot_num)
                db_path_obj = Path(sym_db)
                norm_key = str(db_path_obj.resolve())
                if norm_key in shared_paper_registry:
                    sym_store, sym_svc = shared_paper_registry[norm_key]
                else:
                    sym_store = PaperStore(db_path_obj)
                    sym_store.initialize(
                        initial_balance=Decimal(str(FLOW_PAPER_INITIAL_BALANCE)),
                        leverage=500,
                    )
                    iso_lbl = f"{core_slot_flow_id(sym, slot_num)}_{sym.upper()}"
                    sym_svc = PaperTradingService(
                        sym_store, market_data, isolated_paper_label=iso_lbl
                    )
                    await sym_svc.recover()
                    shared_paper_registry[norm_key] = (sym_store, sym_svc)
                stores[sym.casefold()] = sym_store
                svcs[sym.casefold()] = sym_svc
                paths[sym.casefold()] = sym_db
            return stores, svcs, paths

        l1_stores_by_symbol, l1_services_by_symbol, l1_db_paths_by_symbol = await _init_slot_paper(1)
        l2_stores_by_symbol, l2_services_by_symbol, l2_db_paths_by_symbol = await _init_slot_paper(2)
        l1_paper_store = l1_stores_by_symbol.get("xauusdc")
        l1_paper_service = l1_services_by_symbol.get("xauusdc")
        l2_paper_store = l2_stores_by_symbol.get("xauusdc")
        l2_paper_service = l2_services_by_symbol.get("xauusdc")
        settings.symbol = saved_sym
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol
        if hasattr(market_data, "set_watchlist"):
            market_data.set_watchlist(active_syms)
        logger.info(
            "🧪 [ISOLATED PAPER] Đã khởi tạo tài khoản Paper cô lập 100%% theo từng mã cho L1/B1 & L2/B2 (vốn %s USD/luồng).",
            FLOW_PAPER_INITIAL_BALANCE,
        )
        application.state.l1_paper_store = l1_paper_store
        application.state.l1_paper_service = l1_paper_service
        application.state.l1_stores_by_symbol = l1_stores_by_symbol
        application.state.l1_services_by_symbol = l1_services_by_symbol
        application.state.l1_db_paths_by_symbol = l1_db_paths_by_symbol
        application.state.l2_paper_store = l2_paper_store
        application.state.l2_paper_service = l2_paper_service
        application.state.l2_stores_by_symbol = l2_stores_by_symbol
        application.state.l2_services_by_symbol = l2_services_by_symbol
        application.state.l2_db_paths_by_symbol = l2_db_paths_by_symbol

        from .boss_flow import BossFlowManager

        boss_flow = BossFlowManager(
            settings=settings,
            market_data=market_data,
            live_executor=live_service,
            initial_balance=Decimal(str(FLOW_PAPER_INITIAL_BALANCE)),
        )
        boss_flow.start()
        application.state.boss_flow = boss_flow

        from .experimental_flows import ExperimentalFlowManager
        experimental_flows = ExperimentalFlowManager(
            market_data,
            settings,
            live_executor=live_service,
            config_store=store,
            boss_flow=boss_flow,
            shared_paper_registry=shared_paper_registry,
        )
        await experimental_flows.recover_all()
        if hasattr(trading_service, "selected_symbol") and trading_service.selected_symbol:
            settings.symbol = trading_service.selected_symbol
        if hasattr(market_data, "set_watchlist"):
            market_data.set_watchlist(active_syms)
        application.state.experimental_flows = experimental_flows
        sync_res = sync_all_paper_balances_to_live(application)
        if sync_res.get("ok"):
            logger.info(
                "🔄 [PAPER SYNC] Đã đồng bộ %s luồng mô phỏng (gồm BOSS) về vốn thật %s %s (baseline %s, lỗi=%s).",
                sync_res.get("synced_count"),
                sync_res.get("balance"),
                sync_res.get("currency") or "",
                sync_res.get("baseline_date"),
                len(sync_res.get("errors") or {}),
            )
        else:
            logger.warning(
                "ℹ️ [PAPER SYNC] Chưa đồng bộ được vốn mô phỏng theo MT5 (%s); giữ nguyên số dư DB hiện tại.",
                sync_res.get("error"),
            )
        try:
            summary = ", ".join(
                f"{f['flow_id']}={f['effective_mode']}" for f in experimental_flows.status_all()["flows"]
            )
            logger.info("[EFFECTIVE MODE] Luồng thử nghiệm: %s", summary)
        except Exception as exc:
            logger.debug("Không ghi được tóm tắt effective mode: %s", exc)

        auto_engine = SMCAutoManager(
            store,
            market_data,
            settings,
            live_service,
            active_symbols=active_syms,
            l1_executor=l1_paper_service,
            l1_store=l1_paper_store,
            l1_executors_by_symbol=l1_services_by_symbol,
            l1_stores_by_symbol=l1_stores_by_symbol,
            l2_executor=l2_paper_service,
            l2_store=l2_paper_store,
            l2_executors_by_symbol=l2_services_by_symbol,
            l2_stores_by_symbol=l2_stores_by_symbol,
            experimental_flows=experimental_flows,
            boss_flow=boss_flow,
        )
        auto_engine.set_live_blocked_reason(live_blocked_reason)
        auto_engine.initialize()
        auto_engine.schedule_history_warmup()
        boss_flow.bind_runtime_sources(
            auto_manager=auto_engine,
            experimental_flows=experimental_flows,
            app_state=application.state,
        )
        application.state.smc_auto_engine = auto_engine
        application.state.effective_trading_mode = summarize_flow_modes(
            collect_runtime_flow_modes(auto_engine, experimental_flows, boss_flow=boss_flow)
        )["summary_mode"]

        def _process_tick_batch(quotes: list[Any]) -> None:
            for q in quotes:
                _process_market_tick(
                    trading_service,
                    auto_engine,
                    q,
                    l1_paper_services=l1_services_by_symbol,
                    l2_paper_service=l2_paper_service,
                    l2_paper_services=l2_services_by_symbol,
                    experimental_flows=experimental_flows,
                    boss_flow=boss_flow,
                )

        async def process_tick(quote: Any) -> None:
            await asyncio.to_thread(
                _process_market_tick,
                trading_service,
                auto_engine,
                quote,
                l1_paper_services=l1_services_by_symbol,
                l2_paper_service=l2_paper_service,
                l2_paper_services=l2_services_by_symbol,
                experimental_flows=experimental_flows,
                boss_flow=boss_flow,
            )

        setattr(process_tick, "_batch_sync", _process_tick_batch)

        if hasattr(market_data, "bind_gap_heal_context"):
            market_data.bind_gap_heal_context(auto_engine, enabled=True)

        runtime_task = asyncio.create_task(
            market_data.run(process_tick),
            name="paper-market-data",
        )
        if getattr(market_data, "connected", False) and hasattr(market_data, "trigger_background_gap_heal"):
            market_data.trigger_background_gap_heal(active_syms)

        async def sync_db_state_periodically() -> None:
            from . import liquidity_context
            from .notifier import notify_liquidity_map_updated

            map_path = liquidity_context.DEFAULT_MAP_PATH
            map_digest_path = map_path.parent / ".last_notified_map_plan.json"
            last_map_mtime_ns = map_path.stat().st_mtime_ns if map_path.exists() else 0

            while True:
                try:
                    await asyncio.sleep(5)
                    if map_path.exists():
                        cur_mtime_ns = map_path.stat().st_mtime_ns
                        if cur_mtime_ns != last_map_mtime_ns:
                            loaded_map = await asyncio.to_thread(liquidity_context.load_liquidity_map, force=True)
                            if loaded_map:
                                last_map_mtime_ns = cur_mtime_ns
                                await asyncio.to_thread(
                                    notify_liquidity_map_updated,
                                    settings,
                                    loaded_map,
                                    source="Cập nhật Bản đồ Plan (Automation / Disk)",
                                    sync=True,
                                    digest_state_path=map_digest_path,
                                )
                    if hasattr(auto_engine, "sync_from_db_if_changed"):
                        await asyncio.to_thread(auto_engine.sync_from_db_if_changed)
                    if hasattr(experimental_flows, "sync_from_disk_if_changed"):
                        await asyncio.to_thread(experimental_flows.sync_from_disk_if_changed)
                    if hasattr(live_service, "ensure_ready"):
                        wants_live = (
                            any(
                                getattr(e, "_l1_live_mode", False) or getattr(e, "_l2_live_mode", False)
                                for e in auto_engine.engines.values()
                            )
                            or any(r.config.live_mode for r in experimental_flows.runners.values())
                            or bool(boss_flow.is_live_mode())
                        )
                        if not live_service._initialized and wants_live:
                            ok_now, err_now = await asyncio.to_thread(live_service.ensure_ready)
                        else:
                            snap_now = await asyncio.to_thread(live_service.live_account_snapshot)
                            ok_now = bool(live_service._initialized and snap_now.get("ok"))
                            err_now = None if ok_now else str(snap_now.get("error") or "MT5 Live chưa sẵn sàng")
                        application.state.live_ready = ok_now
                        application.state.live_blocked_reason = err_now
                        auto_engine.set_live_blocked_reason(err_now)
                        application.state.effective_trading_mode = summarize_flow_modes(
                            collect_runtime_flow_modes(auto_engine, experimental_flows, boss_flow=boss_flow)
                        )["summary_mode"]
                    if getattr(live_service, "_initialized", False) and hasattr(live_service, "sync_positions_with_mt5"):
                        await asyncio.to_thread(live_service.sync_positions_with_mt5)
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.debug("Lỗi định kỳ sync cấu hình từ DB: %s", exc)

        sync_task = asyncio.create_task(
            sync_db_state_periodically(),
            name="smc-db-sync",
        )

        async def sync_htf_ohlcv_periodically() -> None:
            import math
            from . import liquidity_context
            from .configs import LIVE_SYMBOLS, get_plan_profile
            from .ingestion import MT5Feed
            from .ohlcv_store import ParquetOHLCVStore
            from .plan_api import rebuild_all_symbols_plan_sync

            await asyncio.sleep(3)
            ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
            tf_secs = {
                "1M": 30 * 86_400,
                "1w": 7 * 86_400,
                "1d": 86_400,
                "4h": 4 * 3_600,
                "3h": 3 * 3_600,
                "1h": 3_600,
                "45min": 45 * 60,
                "15min": 15 * 60,
            }
            is_prod_map_target = (
                Path(settings.ohlcv_dir).resolve()
                == (liquidity_context.DEFAULT_MAP_PATH.parent / "ohlcv").resolve()
            )
            last_rebuilt_hour_epoch: int | None = None
            last_heartbeat_hour_epoch: int | None = None
            cur_map = liquidity_context.load_liquidity_map()
            raw_ts = cur_map.get("updated_at") or cur_map.get("generated_at")
            if raw_ts:
                parsed_ts = liquidity_context._to_utc_dt(str(raw_ts))
                if parsed_ts is not None:
                    last_rebuilt_hour_epoch = int(parsed_ts.timestamp()) // 3600

            while True:
                try:
                    feed_obj = getattr(market_data, "feed", None)
                    fetch_fn = getattr(feed_obj, "fetch_rates", None)
                    is_live_mt5 = bool(
                        callable(fetch_fn)
                        and getattr(market_data, "connected", False)
                        and isinstance(feed_obj, MT5Feed)
                    )
                    if callable(fetch_fn) and getattr(market_data, "connected", False):
                        now_dt = datetime.now(timezone.utc)
                        syms_to_sync = tuple(
                            dict.fromkeys(tuple(LIVE_SYMBOLS) + tuple(auto_engine.active_symbols))
                        )
                        last_rebuilt_hour_epoch, last_heartbeat_hour_epoch = await asyncio.to_thread(
                            _run_htf_ohlcv_sync_cycle,
                            now_dt=now_dt,
                            syms_to_sync=syms_to_sync,
                            tf_secs=tf_secs,
                            ohlcv_store=ohlcv_store,
                            fetch_fn=fetch_fn,
                            market_data=market_data,
                            is_live_mt5=is_live_mt5,
                            is_prod_map_target=is_prod_map_target,
                            last_rebuilt_hour_epoch=last_rebuilt_hour_epoch,
                            last_heartbeat_hour_epoch=last_heartbeat_hour_epoch,
                            get_plan_profile_fn=get_plan_profile,
                            rebuild_plan_fn=rebuild_all_symbols_plan_sync,
                            load_map_fn=liquidity_context.load_liquidity_map,
                            clock_fn=lambda: datetime.now(timezone.utc),
                        )
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning("Lỗi định kỳ sync HTF OHLCV cho bản đồ thanh khoản: %s", exc)
                try:
                    now_ep = datetime.now(timezone.utc).timestamp()
                    period_s = 900.0
                    buf_s = 5.0
                    next_ep = (math.floor((now_ep - buf_s) / period_s) + 1) * period_s + buf_s
                    sleep_s = max(1.0, min(period_s + buf_s, next_ep - now_ep))
                    await asyncio.sleep(sleep_s)
                except asyncio.CancelledError:
                    break

        htf_ohlcv_task = asyncio.create_task(
            sync_htf_ohlcv_periodically(),
            name="htf-ohlcv-sync",
        )

        async def run_daily_audit_periodically() -> None:
            from app.llm_audit import run_daily_audit_pipeline_if_due

            await asyncio.sleep(15.0)
            while True:
                try:
                    res = await asyncio.to_thread(run_daily_audit_pipeline_if_due)
                    if res.get("status") == "ok":
                        logger.info("Báo cáo ngày tự động hoàn tất (%s): %s", res.get("date"), res.get("ai_result"))
                    elif res.get("status") == "error":
                        logger.warning("Báo cáo ngày tự động lỗi (%s): %s", res.get("date"), res.get("message") or res.get("ai_result"))
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning("Lỗi chạy tự động báo cáo ngày: %s", exc)
                try:
                    await asyncio.sleep(300.0)
                except asyncio.CancelledError:
                    break

        daily_audit_task = asyncio.create_task(
            run_daily_audit_periodically(),
            name="daily-audit-auto-cli",
        )

        async def run_monthly_audit_periodically() -> None:
            from app.llm_audit import run_monthly_audit_pipeline_if_due

            await asyncio.sleep(20.0)
            while True:
                try:
                    res = await asyncio.to_thread(run_monthly_audit_pipeline_if_due)
                    if res.get("status") == "ok":
                        logger.info("Báo cáo tháng tự động hoàn tất (%s): %s", res.get("month"), res.get("ai_result"))
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning("Lỗi chạy tự động báo cáo tháng: %s", exc)
                try:
                    await asyncio.sleep(300.0)
                except asyncio.CancelledError:
                    break

        monthly_audit_task = asyncio.create_task(
            run_monthly_audit_periodically(),
            name="monthly-audit-auto-cli",
        )

        async def sync_cftc_cot_periodically() -> None:
            from app.boss_flow import refresh_cftc_cot_cache_if_stale

            await asyncio.sleep(10.0)
            while True:
                try:
                    res = await asyncio.to_thread(
                        refresh_cftc_cot_cache_if_stale,
                        max_age_hours=12.0,
                    )
                    if res.get("ok") and not res.get("skipped"):
                        logger.info(
                            "📊 [BOSS COT] Đã làm mới CFTC COT cache (%d hợp đồng): %s",
                            len(res.get("updated_contracts") or []),
                            ", ".join(res.get("updated_contracts") or []),
                        )
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning("Lỗi định kỳ cập nhật CFTC COT cache: %s", exc)
                try:
                    await asyncio.sleep(6 * 3600.0)
                except asyncio.CancelledError:
                    break

        cftc_cot_task = asyncio.create_task(
            sync_cftc_cot_periodically(),
            name="boss-cftc-cot-sync",
        )

        async def cleanup_stale_mmap_periodically() -> None:
            import tempfile
            from datetime import timedelta
            from app.vector_core import cleanup_stale_mmap_dirs

            roots = (Path(__file__).resolve().parent.parent / "scratch", Path(tempfile.gettempdir()))
            while True:
                try:
                    now_utc = datetime.now(timezone.utc)
                    target_utc = now_utc.replace(hour=20, minute=40, second=0, microsecond=0)
                    if target_utc <= now_utc:
                        target_utc += timedelta(days=1)
                    await asyncio.sleep(max(1.0, (target_utc - now_utc).total_seconds()))
                    removed = await asyncio.to_thread(cleanup_stale_mmap_dirs, roots, max_age_hours=24.0)
                    if removed:
                        logger.info("Đã dọn %d thư mục mmap tạm quá hạn: %s", len(removed), ", ".join(removed))
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning("Lỗi dọn thư mục mmap tạm: %s", exc)
                    try:
                        await asyncio.sleep(3600.0)
                    except asyncio.CancelledError:
                        break

        mmap_cleanup_task = asyncio.create_task(
            cleanup_stale_mmap_periodically(),
            name="daily-mmap-cleanup",
        )

        def report_bg_task_failure(task: asyncio.Task[None]) -> None:
            if task.cancelled():
                return
            error = task.exception()
            if error is not None:
                logger.error(
                    "Background task %s stopped unexpectedly: %s",
                    task.get_name(),
                    error,
                    exc_info=(type(error), error, error.__traceback__),
                )

        sync_task.add_done_callback(report_bg_task_failure)
        htf_ohlcv_task.add_done_callback(report_bg_task_failure)
        daily_audit_task.add_done_callback(report_bg_task_failure)
        monthly_audit_task.add_done_callback(report_bg_task_failure)
        cftc_cot_task.add_done_callback(report_bg_task_failure)
        mmap_cleanup_task.add_done_callback(report_bg_task_failure)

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
        boss_flow = getattr(application.state, "boss_flow", None)
        if boss_flow is not None:
            boss_flow.stop()
        _set_windows_system_awake(False)
        await market_data.stop()
        tasks = [
            task
            for task in (
                runtime_task,
                sync_task,
                htf_ohlcv_task,
                daily_audit_task,
                monthly_audit_task,
                cftc_cot_task,
                mmap_cleanup_task,
            )
            if task is not None
        ]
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


import ipaddress

_MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost", "testclient"}
_TAILSCALE_NETS = (
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("fd7a:115c:a1e0::/48"),
)
_REMOTE_AUTH_COOKIE = "radar_remote_session"


def _is_loopback_host(host: str) -> bool:
    clean = (host or "").strip().lower()
    if not clean:
        return False
    if clean in _LOOPBACK_HOSTS:
        return True
    if clean.startswith("[") and clean.endswith("]"):
        clean = clean[1:-1]
    if "%" in clean:
        clean = clean.split("%", 1)[0]
    try:
        return ipaddress.ip_address(clean).is_loopback
    except ValueError:
        return False


def _is_trusted_local_or_tailnet_host(host: str) -> bool:
    clean = (host or "").strip().lower()
    if not clean:
        return False
    if clean in _LOOPBACK_HOSTS:
        return True
    if clean.startswith("[") and clean.endswith("]"):
        clean = clean[1:-1]
    if "%" in clean:
        clean = clean.split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(clean)
    except ValueError:
        return False
    return addr.is_loopback or any(addr in net for net in _TAILSCALE_NETS)


def _is_trusted_xff_chain(raw_xff: str | None) -> bool:
    if raw_xff is None:
        return True
    parts = [p.strip() for p in raw_xff.split(",") if p.strip()]
    if not parts:
        return False
    return all(_is_trusted_local_or_tailnet_host(p) for p in parts)


def _has_valid_radar_api_key(request: Request) -> bool:
    env_key = os.getenv("API_KEY")
    configured = (env_key if env_key is not None else (getattr(get_settings(), "api_key", None) or "")).strip()
    provided = (request.headers.get("X-Radar-Key") or "").strip()
    return bool(configured and provided and hmac.compare_digest(provided, configured))


def _make_remote_session_token(pin: str) -> str:
    return hmac.new(pin.encode("utf-8"), b"radartrading-tailscale-v1", "sha256").hexdigest()


def _render_remote_pin_login_html(error_msg: str = "") -> str:
    safe_err = html.escape(str(error_msg), quote=True) if error_msg else ""
    err_block = (
        f'<div style="color:#fb7185;font-size:13px;margin-bottom:10px;font-weight:600;">{safe_err}</div>'
        if safe_err
        else ""
    )
    return f"""<!doctype html>
<html lang="vi">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>RadarTrading • Xác thực Truy cập Từ xa</title>
  <style>
    body {{
      margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center;
      background:#1a0b0f; color:#fff8ee; font-family:system-ui,-apple-system,sans-serif; padding:16px;
    }}
    .box {{
      width:100%; max-width:360px; padding:24px 22px; border-radius:8px;
      background:linear-gradient(180deg,#2a131a,#1a0b0f);
      border:1px solid rgba(245,197,66,0.58); box-shadow:0 16px 38px rgba(0,0,0,0.65);
      text-align:center;
    }}
    h2 {{ margin:0 0 6px; color:#fde68a; font-size:20px; }}
    p {{ margin:0 0 16px; color:#dec4b8; font-size:12.5px; }}
    input {{
      width:100%; box-sizing:border-box; padding:11px 12px; border-radius:6px;
      border:1px solid rgba(245,197,66,0.45); background:#12070a; color:#fff8ee;
      font-size:15px; text-align:center; margin-bottom:12px; outline:none;
    }}
    button {{
      width:100%; padding:11px; border-radius:6px; border:1px solid #f5c542;
      background:linear-gradient(135deg,#b91c1c,#6e101c); color:#fef08a;
      font-weight:700; font-size:14px; cursor:pointer;
    }}
  </style>
</head>
<body>
  <form class="box" method="post" action="/auth/remote-pin">
    <h2>🔒 RadarTrading Private</h2>
    <p>Nhập mã PIN truy cập từ xa qua Tailscale</p>
    {err_block}
    <input type="password" name="pin" placeholder="Mã PIN bảo mật" autofocus required>
    <button type="submit">Mở khóa Bảng điều khiển</button>
  </form>
</body>
</html>"""


@app.post("/auth/remote-pin", response_class=HTMLResponse)
async def submit_remote_pin(request: Request) -> Response:
    client_host = (request.client.host if request.client else "") or ""
    raw_xff = request.headers.get("X-Forwarded-For")
    has_fwd = bool(raw_xff is not None or request.headers.get("X-Forwarded-Host") is not None)
    if (
        not _is_trusted_local_or_tailnet_host(client_host)
        or (has_fwd and not _is_loopback_host(client_host))
        or not _is_trusted_xff_chain(raw_xff)
    ):
        return JSONResponse(
            status_code=403,
            content={"detail": "Từ chối xác thực PIN từ địa chỉ IP hoặc header proxy không tin cậy."},
        )
    configured_pin = (os.getenv("RADAR_REMOTE_PIN") or "").strip()
    if not configured_pin:
        return RedirectResponse(url="/", status_code=303)
    body_bytes = await request.body()
    from urllib.parse import parse_qs

    parsed = parse_qs(body_bytes.decode("utf-8", errors="ignore"))
    submitted = (parsed.get("pin", [""])[0] or "").strip()
    if submitted and hmac.compare_digest(submitted, configured_pin):
        resp = RedirectResponse(url="/", status_code=303)
        resp.set_cookie(
            key=_REMOTE_AUTH_COOKIE,
            value=_make_remote_session_token(configured_pin),
            max_age=30 * 86400,
            httponly=True,
            samesite="lax",
            secure=(
                _is_loopback_host(client_host)
                and request.headers.get("x-forwarded-proto", "").lower() == "https"
            ),
        )
        return resp
    return HTMLResponse(content=_render_remote_pin_login_html("Mã PIN không đúng, vui lòng thử lại."), status_code=401)


@app.middleware("http")
async def require_key_for_remote_mutations(request: Request, call_next: Any) -> Any:
    path = request.url.path

    if request.headers.get("Tailscale-Funnel-Request"):
        logger.warning("Chặn truy cập công cộng qua Tailscale Funnel tới %s", path)
        return JSONResponse(
            status_code=403,
            content={"detail": "RadarTrading chỉ cho phép Tailscale Serve nội bộ (Tailnet), không cho phép Funnel công cộng."},
        )

    client_host = (request.client.host if request.client else "") or ""
    raw_xff = request.headers.get("X-Forwarded-For")
    is_proxied = bool(raw_xff is not None or request.headers.get("X-Forwarded-Host") is not None)
    is_loopback = _is_loopback_host(client_host)
    is_spoofed_proxy = is_proxied and not is_loopback
    xff_trusted = _is_trusted_xff_chain(raw_xff)

    configured_pin = (os.getenv("RADAR_REMOTE_PIN") or "").strip()
    if (
        (is_proxied or not is_loopback)
        and configured_pin
        and path != "/auth/remote-pin"
        and not path.startswith("/api/bridge")
    ):
        if is_spoofed_proxy or not xff_trusted or not _is_trusted_local_or_tailnet_host(client_host):
            if not (path.startswith("/api/") and _has_valid_radar_api_key(request)):
                return JSONResponse(
                    status_code=403,
                    content={"detail": "Từ chối truy cập từ địa chỉ IP hoặc header X-Forwarded-For không tin cậy."},
                )
        else:
            cookie_tok = (request.cookies.get(_REMOTE_AUTH_COOKIE) or "").strip()
            expected_tok = _make_remote_session_token(configured_pin)
            has_pin_session = bool(cookie_tok and hmac.compare_digest(cookie_tok, expected_tok))
            if not has_pin_session and not (path.startswith("/api/") and _has_valid_radar_api_key(request)):
                if path.startswith("/api/"):
                    return JSONResponse(status_code=401, content={"detail": "Yêu cầu mở khóa mã PIN truy cập từ xa."})
                return HTMLResponse(content=_render_remote_pin_login_html(), status_code=401)

    if request.method in _MUTATING_METHODS and path.startswith("/api/") and not path.startswith("/api/bridge"):
        if (
            (is_proxied and not configured_pin)
            or is_spoofed_proxy
            or not xff_trusted
            or not _is_trusted_local_or_tailnet_host(client_host)
        ):
            if not _has_valid_radar_api_key(request):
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
        return obj.model_dump()
    except Exception:
        return jsonable_encoder(obj)


def _snapshot_dict_from_store(settings: Any, symbol: str) -> dict[str, Any] | None:
    snap = snapshot_from_store(settings, symbol=symbol)
    if snap is None:
        return None
    return _to_dict(snap)


@app.get("/api/snapshot")
async def api_snapshot(symbol: str | None = None) -> Any:
    settings = get_settings()
    target_symbol = (symbol or "").strip() or _selected_symbol()
    import time

    t0 = time.perf_counter()
    try:
        snap_dict = await asyncio.to_thread(_snapshot_dict_from_store, settings, target_symbol)
    except Exception as exc:
        logger.exception("Snapshot error: %s", exc)
        raise HTTPException(status_code=500, detail="Lỗi xử lý snapshot, xem log server.")
    if snap_dict is None:
        raise HTTPException(
            status_code=404,
            detail=f"Không có dữ liệu tick cho symbol {target_symbol}.",
        )
    elapsed = time.perf_counter() - t0
    logger.info("api_snapshot success | symbol=%s elapsed=%.3fs", target_symbol, elapsed)
    return snap_dict


@app.get("/favicon.ico")
async def favicon() -> Response:
    return Response(content=FAVICON_SVG, media_type="image/svg+xml")


def _slot_expected_origins(slot_num: int, sym_key: str) -> tuple[str, ...]:
    return core_slot_matching_origins(sym_key, slot_num)


def _slot_flow_status(slot_num: int, symbol: str | None) -> dict[str, Any]:
    target_sym = (symbol or _selected_symbol() or "XAUUSDc").strip()
    sym_key = target_sym.casefold()
    auto_mgr = getattr(app.state, "smc_auto_engine", None) or getattr(app.state, "auto_manager", None)
    eng = auto_mgr.get_engine(target_sym) if auto_mgr is not None and hasattr(auto_mgr, "get_engine") else None
    mode_attr = "_l1_live_mode" if slot_num == 1 else "_l2_live_mode"
    requested_live = bool(eng is not None and getattr(eng, mode_attr, False))

    if requested_live:
        live_svc = getattr(app.state, "live_service", None) or getattr(app.state, "trading_service", None)
        snap = (
            live_svc.live_account_snapshot()
            if live_svc is not None and hasattr(live_svc, "live_account_snapshot")
            else {"ok": False, "error": "Dịch vụ Live MT5 chưa sẵn sàng", "balance": None, "equity": None, "currency": None}
        )
        live_db_path = getattr(get_settings(), "paper_db_path", "data/paper_trading.sqlite3")
        if not snap.get("ok"):
            return _to_dict({
                "enabled": True,
                "live_mode": True,
                "symbol": target_sym,
                "db_path": live_db_path,
                "account_ok": False,
                "account_error": snap.get("error"),
                "account_currency": snap.get("currency"),
                "balance": None,
                "equity": None,
                "margin_used": 0,
                "margin_available": 0,
                "leverage": 0,
                "open_positions": [],
                "closed_count": 0,
                "wins": 0,
                "losses": 0,
                "realized_pnl": 0,
                "recent_trades": [],
            })
        live_store = getattr(live_svc, "store", None)
        try:
            summary = live_svc.account_summary()
        except TradingUnavailableError as exc:
            return _to_dict({
                "enabled": True,
                "live_mode": True,
                "symbol": target_sym,
                "db_path": live_db_path,
                "account_ok": False,
                "account_error": str(exc),
                "account_currency": snap.get("currency"),
                "balance": None,
                "equity": None,
                "margin_used": 0,
                "margin_available": 0,
                "leverage": 0,
                "open_positions": [],
                "closed_count": 0,
                "wins": 0,
                "losses": 0,
                "realized_pnl": 0,
                "recent_trades": [],
            })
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
        expected_origins = _slot_expected_origins(slot_num, sym_key)
        open_pos = [
            p for p in all_open
            if str(p.get("symbol", "")).strip().casefold() == sym_key
            and (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) in expected_origins
        ]
        history = [
            t for t in all_hist
            if t.position.symbol.strip().casefold() == sym_key
            and origins_map.get(t.position.position_id) in expected_origins
        ]
        wins = sum(1 for t in history if t.realized_pnl > 0)
        losses = sum(1 for t in history if t.realized_pnl < 0)
        total_pnl = sum((t.realized_pnl for t in history), Decimal("0"))
        live_notes_map = (
            live_store.get_close_notes_bulk([t.position.position_id for t in history[:20]])
            if live_store is not None and hasattr(live_store, "get_close_notes_bulk")
            else {}
        )
        return _to_dict({
            "enabled": True,
            "live_mode": True,
            "symbol": target_sym,
            "db_path": live_db_path,
            "account_ok": True,
            "account_error": None,
            "account_currency": snap.get("currency"),
            "balance": snap.get("balance"),
            "equity": snap.get("equity"),
            "margin_used": summary.margin_used,
            "margin_available": summary.margin_available,
            "leverage": summary.leverage,
            "open_positions": open_pos,
            "closed_count": len(history),
            "wins": wins,
            "losses": losses,
            "realized_pnl": total_pnl,
            "recent_trades": [
                _trade_data(t, close_info=live_notes_map.get(t.position.position_id))
                for t in history[:20]
            ],
        })

    svcs_attr = "l1_services_by_symbol" if slot_num == 1 else "l2_services_by_symbol"
    stores_attr = "l1_stores_by_symbol" if slot_num == 1 else "l2_stores_by_symbol"
    paths_attr = "l1_db_paths_by_symbol" if slot_num == 1 else "l2_db_paths_by_symbol"
    fallback_svc_attr = "l1_paper_service" if slot_num == 1 else "l2_paper_service"
    fallback_store_attr = "l1_paper_store" if slot_num == 1 else "l2_paper_store"
    fallback_db = core_slot_paper_db_relpath(target_sym, slot_num)

    svcs = getattr(app.state, svcs_attr, {}) or {}
    stores = getattr(app.state, stores_attr, {}) or {}
    db_paths = getattr(app.state, paths_attr, {}) or {}
    prof_slot = get_symbol_profile(target_sym)
    if slot_num == 1 and prof_slot is not None and not prof_slot.enable_luong_1:
        return {"enabled": False, "mode": "disabled", "symbol": target_sym}
    if slot_num == 2 and prof_slot is not None and not prof_slot.enable_luong_2:
        return {"enabled": False, "mode": "disabled", "symbol": target_sym}
    iso_svc = svcs.get(sym_key) if svcs else getattr(app.state, fallback_svc_attr, None)
    iso_store = stores.get(sym_key) if stores else getattr(app.state, fallback_store_attr, None)
    if iso_svc is None or iso_store is None:
        return {"enabled": False, "mode": "disabled", "symbol": target_sym}
    iso_db_path = db_paths.get(sym_key, fallback_db)
    iso_acc_ccy = str(getattr(iso_svc, "account_currency", "") or "").strip().upper() or None
    try:
        summary = iso_svc.account_summary()
    except TradingUnavailableError as exc:
        return _to_dict({
            "enabled": True,
            "live_mode": False,
            "symbol": target_sym,
            "db_path": iso_db_path,
            "account_ok": False,
            "account_error": str(exc),
            "account_currency": iso_acc_ccy,
            "balance": None,
            "equity": None,
            "margin_used": 0,
            "margin_available": 0,
            "leverage": 0,
            "open_positions": [],
            "closed_count": 0,
            "wins": 0,
            "losses": 0,
            "realized_pnl": 0,
            "recent_trades": [],
        })
    open_pos = iso_svc.open_positions() if hasattr(iso_svc, "open_positions") else iso_store.get_open_positions()
    history = iso_store.get_history(limit=50)
    wins = sum(1 for t in history if t.realized_pnl > 0)
    losses = sum(1 for t in history if t.realized_pnl < 0)
    total_pnl = sum((t.realized_pnl for t in history), Decimal("0"))
    iso_notes_map = (
        iso_store.get_close_notes_bulk([t.position.position_id for t in history[:20]])
        if hasattr(iso_store, "get_close_notes_bulk")
        else {}
    )
    return _to_dict({
        "enabled": True,
        "live_mode": False,
        "symbol": target_sym,
        "db_path": iso_db_path,
        "account_ok": True,
        "account_error": None,
        "account_currency": iso_acc_ccy,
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
        "recent_trades": [
            _trade_data(t, close_info=iso_notes_map.get(t.position.position_id))
            for t in history[:20]
        ],
    })


def verify_live_position_ownership(
    live_svc: Any,
    position_id: str,
    expected_symbol: str,
    expected_origins: tuple[str, ...] | set[str],
) -> None:
    pid_str = str(position_id).strip()
    open_list: list[Any] = []
    if hasattr(live_svc, "open_positions"):
        open_list = list(live_svc.open_positions() or [])
    else:
        live_store_tmp = getattr(live_svc, "store", None)
        if live_store_tmp is not None and hasattr(live_store_tmp, "get_open_positions"):
            open_list = list(live_store_tmp.get_open_positions() or [])

    matched_pos: Any = None
    for row in open_list:
        row_pid = str(row.get("position_id", "") if isinstance(row, dict) else getattr(row, "position_id", "")).strip()
        if row_pid == pid_str:
            matched_pos = row
            break
    if matched_pos is None:
        raise LookupError(f"Không tìm thấy vị thế Live đang mở #{pid_str}.")

    pos_sym = str(
        matched_pos.get("symbol", "") if isinstance(matched_pos, dict) else getattr(matched_pos, "symbol", "")
    ).strip()
    pos_origin = (
        matched_pos.get("origin") if isinstance(matched_pos, dict) else getattr(matched_pos, "origin", None)
    )
    live_store = getattr(live_svc, "store", None)
    if not pos_origin and live_store is not None and hasattr(live_store, "get_position_origin"):
        try:
            pos_origin = live_store.get_position_origin(pid_str)
        except Exception:
            pos_origin = None

    if pos_sym.casefold() != expected_symbol.strip().casefold() or pos_origin not in set(expected_origins):
        raise PermissionError(
            f"Từ chối đóng vị thế #{pid_str} (symbol={pos_sym}, origin={pos_origin!r}): "
            f"không thuộc luồng {expected_symbol} {tuple(expected_origins)}."
        )


def _slot_flow_close(slot_num: int, position_id: str, symbol: str | None) -> dict[str, Any]:
    target_sym = (symbol or _selected_symbol() or "XAUUSDc").strip()
    sym_key = target_sym.casefold()
    auto_mgr = getattr(app.state, "smc_auto_engine", None) or getattr(app.state, "auto_manager", None)
    eng = auto_mgr.get_engine(target_sym) if auto_mgr is not None and hasattr(auto_mgr, "get_engine") else None
    mode_attr = "_l1_live_mode" if slot_num == 1 else "_l2_live_mode"
    if eng is not None and getattr(eng, mode_attr, False):
        live_svc = getattr(app.state, "live_service", None) or getattr(app.state, "trading_service", None)
        if live_svc is None or not bool(getattr(app.state, "live_ready", False)):
            raise HTTPException(status_code=503, detail="Dịch vụ Live MT5 chưa sẵn sàng.")
        try:
            verify_live_position_ownership(
                live_svc,
                position_id,
                target_sym,
                _slot_expected_origins(slot_num, sym_key),
            )
            trade = live_svc.close_position(position_id)
            return _to_dict({"status": "closed", "trade": trade})
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PermissionError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    prof_slot = get_symbol_profile(target_sym)
    if slot_num == 1 and prof_slot is not None and not prof_slot.enable_luong_1:
        raise HTTPException(status_code=400, detail=f"{target_sym}: Luồng L1 đã bị loại bỏ khỏi hồ sơ chiến lược.")
    if slot_num == 2 and prof_slot is not None and not prof_slot.enable_luong_2:
        raise HTTPException(status_code=400, detail=f"{target_sym}: Luồng L2 đã bị loại bỏ khỏi hồ sơ chiến lược.")
    svcs_attr = "l1_services_by_symbol" if slot_num == 1 else "l2_services_by_symbol"
    fallback_svc_attr = "l1_paper_service" if slot_num == 1 else "l2_paper_service"
    svcs = getattr(app.state, svcs_attr, {}) or {}
    iso_svc = svcs.get(sym_key) if svcs else getattr(app.state, fallback_svc_attr, None)
    if iso_svc is None:
        raise HTTPException(status_code=404, detail=f"L{slot_num} service chưa được kích hoạt.")
    try:
        trade = iso_svc.close_position(position_id)
        return _to_dict({"status": "closed", "trade": trade})
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/flows")
def api_get_all_flows(request: Request) -> dict[str, Any]:
    from .paper_api import get_experimental_flows
    return get_experimental_flows(request)


@app.post("/api/flows/{flow_id}/config")
def api_update_flow_config(
    flow_id: str,
    payload: ExperimentalFlowConfigRequest,
    request: Request,
) -> dict[str, Any]:
    from .paper_api import update_experimental_flow_config
    return update_experimental_flow_config(flow_id, payload, request)


@app.post("/api/flows/{flow_id}/positions/{position_id}/close")
async def api_close_flow_position(
    flow_id: str,
    position_id: str,
    request: Request,
) -> dict[str, Any]:
    from .paper_api import close_experimental_flow_position
    return await close_experimental_flow_position(flow_id, position_id, request)


async def _read_optional_json_dict(request: Request) -> dict[str, Any]:
    raw_bytes = await request.body()
    if not raw_bytes or not raw_bytes.strip():
        return {}
    try:
        parsed = json.loads(raw_bytes)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Payload JSON không hợp lệ: {exc}") from exc
    if not isinstance(parsed, dict):
        raise HTTPException(status_code=400, detail="Payload JSON bắt buộc là object (dict).")
    return parsed


def _optional_mode_field_or_400(body: dict[str, Any], key: str = "mode") -> str | None:
    if key not in body or body[key] is None:
        return None
    raw = body[key]
    if not isinstance(raw, str):
        raise HTTPException(status_code=400, detail=f"Trường '{key}' phải là 'paper' hoặc 'live'.")
    val = raw.strip().lower()
    if not val:
        return None
    if val not in ("paper", "live"):
        raise HTTPException(status_code=400, detail=f"Trường '{key}' chỉ nhận 'paper' hoặc 'live'.")
    return val


@app.post("/api/flows/{flow_id}/positions/{position_id}/evaluate-close")
async def api_evaluate_flow_position_close(
    flow_id: str,
    position_id: str,
    request: Request,
) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    body = await _read_optional_json_dict(request)
    auto_exec = _optional_bool_field_or_400(body, "auto_execute") if "auto_execute" in body else None
    sync_flag = bool(_optional_bool_field_or_400(body, "sync")) if "sync" in body else False
    mode_val = _optional_mode_field_or_400(body, "mode")
    try:
        return await asyncio.to_thread(
            boss_flow.evaluate_position_close,
            position_id=position_id,
            flow_id=flow_id,
            mode=mode_val,
            auto_execute=auto_exec,
            sync=sync_flag,
            app_state=request.app.state,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/positions/open")
def api_list_all_open_positions(
    request: Request,
    flow_id: str | None = None,
    symbol: str | None = None,
    mode: str | None = None,
) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        return {"positions": [], "count": 0}
    items = boss_flow.list_system_open_positions(
        flow_id=flow_id,
        symbol=symbol,
        mode=mode,
        app_state=request.app.state,
    )
    return {"positions": items, "count": len(items)}


@app.post("/api/positions/evaluate-close")
async def api_evaluate_open_position_close(request: Request) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    body = await _read_json_object_or_400(request)
    pid = str(body.get("position_id") or "").strip()
    if not pid:
        raise HTTPException(status_code=400, detail="Thiếu trường 'position_id'.")
    fid = str(body["flow_id"]).strip() if body.get("flow_id") else None
    mode_val = _optional_mode_field_or_400(body, "mode")
    auto_exec = _optional_bool_field_or_400(body, "auto_execute") if "auto_execute" in body else None
    sync_flag = bool(_optional_bool_field_or_400(body, "sync")) if "sync" in body else False
    try:
        return await asyncio.to_thread(
            boss_flow.evaluate_position_close,
            position_id=pid,
            flow_id=fid,
            mode=mode_val,
            auto_execute=auto_exec,
            sync=sync_flag,
            app_state=request.app.state,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/positions/evaluate-close-all")
async def api_evaluate_all_open_positions_close(request: Request) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    body = await _read_optional_json_dict(request)
    fid = str(body["flow_id"]).strip() if body.get("flow_id") else None
    sym = str(body["symbol"]).strip() if body.get("symbol") else None
    mode_val = _optional_mode_field_or_400(body, "mode")
    auto_exec = _optional_bool_field_or_400(body, "auto_execute") if "auto_execute" in body else None
    sync_flag = bool(_optional_bool_field_or_400(body, "sync")) if "sync" in body else False
    try:
        return await asyncio.to_thread(
            boss_flow.evaluate_all_open_positions_close,
            flow_id=fid,
            symbol=sym,
            mode=mode_val,
            auto_execute=auto_exec,
            sync=sync_flag,
            app_state=request.app.state,
        )
    except OverflowError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/flows/{flow_id}/trigger-boss")
def api_trigger_flow_boss(
    flow_id: str,
    request: Request,
) -> dict[str, Any]:
    from .paper_api import trigger_experimental_flow_boss
    return trigger_experimental_flow_boss(flow_id, request)


@app.get("/api/l1-paper/status")
def api_l1_paper_status(symbol: str | None = None) -> Any:
    return _slot_flow_status(1, symbol)


@app.post("/api/l1-paper/positions/{position_id}/close")
def api_l1_paper_close_position(position_id: str, symbol: str | None = None) -> Any:
    return _slot_flow_close(1, position_id, symbol)


@app.get("/api/l2-paper/status")
def api_l2_paper_status(symbol: str | None = None) -> Any:
    return _slot_flow_status(2, symbol)


@app.post("/api/l2-paper/positions/{position_id}/close")
def api_l2_paper_close_position(position_id: str, symbol: str | None = None) -> Any:
    return _slot_flow_close(2, position_id, symbol)


@app.post("/api/paper/sync-live-balance")
def api_paper_sync_live_balance(request: Request) -> dict[str, Any]:
    return sync_all_paper_balances_to_live(request.app)


@app.get("/api/liquidity-pools")
async def api_liquidity_pools(tf: str = "45min") -> Any:
    settings = get_settings()
    symbol = _selected_symbol()
    try:
        res = await asyncio.to_thread(liquidity_pools, settings, symbol=symbol, timeframe=tf)
    except Exception as exc:
        logger.exception("Pools error: %s", exc)
        raise HTTPException(status_code=500, detail="Lỗi xử lý liquidity pools.")
    return _to_dict(res)


_HERE = Path(__file__).resolve().parent
TEMPLATES_DIR = (_HERE / "templates") if (_HERE / "templates").is_dir() else (_HERE / "app" / "templates")
STATIC_DIR = (_HERE / "static") if (_HERE / "static").is_dir() else (_HERE / "app" / "static")

if STATIC_DIR.is_dir():
    from starlette.staticfiles import StaticFiles

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def load_support_html() -> str:
    index_tpl = (TEMPLATES_DIR / "index.html").read_text(encoding="utf-8")
    plan_panel_path = TEMPLATES_DIR / "plan_panel.html"
    plan_panel = plan_panel_path.read_text(encoding="utf-8") if plan_panel_path.exists() else ""
    analysis_panel = (TEMPLATES_DIR / "analysis_panel.html").read_text(encoding="utf-8")
    report_panel_path = TEMPLATES_DIR / "report_panel.html"
    report_panel = report_panel_path.read_text(encoding="utf-8") if report_panel_path.exists() else ""
    styles_css = (STATIC_DIR / "css" / "styles.css").read_text(encoding="utf-8")
    app_js = (STATIC_DIR / "js" / "app.js").read_text(encoding="utf-8")

    return (
        index_tpl
        .replace("<!-- {{STYLES}} -->", f"<style>\n{styles_css}\n</style>")
        .replace("<!-- {{PLAN_PANEL}} -->", plan_panel)
        .replace("<!-- {{ANALYSIS_PANEL}} -->", analysis_panel)
        .replace("<!-- {{REPORT_PANEL}} -->", report_panel)
        .replace("<!-- {{SCRIPTS}} -->", f"<script>\n{app_js}\n</script>")
    )


@app.get("/api/support/trading-report")
def get_support_trading_report(
    symbol: str = "XAUUSDc",
    period: str = "30d",
    mode: str = "all",
    origin: str = "all",
) -> dict[str, Any]:
    from app.trading_report import build_symbol_trading_report

    return build_symbol_trading_report(symbol, period=period, mode_filter=mode, origin_filter=origin)


def load_index_html() -> str:
    return load_support_html()


def load_xau_dashboard_html() -> str:
    tpl = (TEMPLATES_DIR / "xau_dashboard.html").read_text(encoding="utf-8")
    xau_js = (STATIC_DIR / "js" / "xau_app.js").read_text(encoding="utf-8")
    return tpl.replace("<!-- {{SCRIPTS}} -->", f"<script>\n{xau_js}\n</script>")


def load_monthly_audit_html() -> str:
    tpl = (TEMPLATES_DIR / "monthly_audit.html").read_text(encoding="utf-8")
    styles_css = (STATIC_DIR / "css" / "styles.css").read_text(encoding="utf-8")
    ma_js = (STATIC_DIR / "js" / "monthly_audit.js").read_text(encoding="utf-8")
    return (
        tpl
        .replace("<!-- {{STYLES}} -->", f"<style>\n{styles_css}\n</style>")
        .replace("<!-- {{SCRIPTS}} -->", f"<script>\n{ma_js}\n</script>")
    )


def _read_monthly_audit_payload(file: str | None = None, root_dir: Path | None = None) -> dict[str, Any]:
    if root_dir is not None:
        root = Path(root_dir)
    else:
        cwd_root = Path.cwd()
        if (cwd_root / "data" / "tuning" / "monthly_audit_summary.json").exists() or (
            cwd_root / "reports" / "monthly_strategy_audit_latest.md"
        ).exists():
            root = cwd_root
        else:
            root = _HERE.parent
    summary_path = root / "data" / "tuning" / "monthly_audit_summary.json"
    reports_dir = root / "reports"
    summary: dict[str, Any] = {}
    if summary_path.exists():
        try:
            loaded_summary = json.loads(summary_path.read_text(encoding="utf-8"))
            if isinstance(loaded_summary, dict):
                summary = loaded_summary
        except Exception:
            summary = {}

    files: list[str] = []
    if reports_dir.is_dir():
        files = sorted(
            [p.name for p in reports_dir.glob("monthly_strategy_audit_*.md")],
            key=lambda name: (0 if name == "monthly_strategy_audit_latest.md" else 1, name),
        )

    selected = (file or "monthly_strategy_audit_latest.md").strip()
    if (
        "/" in selected
        or "\\" in selected
        or ".." in selected
        or ":" in selected
        or "\x00" in selected
        or not selected.endswith(".md")
    ):
        selected = "monthly_strategy_audit_latest.md"
    reports_resolved = reports_dir.resolve()
    md_path = (reports_dir / selected).resolve()
    if md_path.parent != reports_resolved:
        selected = "monthly_strategy_audit_latest.md"
        md_path = (reports_dir / selected).resolve()
    if not md_path.is_file() and (reports_dir / "monthly_strategy_audit_latest.md").is_file():
        selected = "monthly_strategy_audit_latest.md"
        md_path = (reports_dir / selected).resolve()

    markdown = md_path.read_text(encoding="utf-8", errors="replace") if md_path.is_file() else ""
    gen_vn = "-"
    if summary.get("generated_at"):
        try:
            dt = datetime.fromisoformat(str(summary["generated_at"])).astimezone(timezone(timedelta(hours=7)))
            gen_vn = dt.strftime("%d/%m/%Y %H:%M:%S")
        except Exception:
            gen_vn = str(summary["generated_at"])

    from app.llm_audit import extract_patch_from_markdown

    return {
        "generated_at_vn": gen_vn,
        "selected_file": selected,
        "files": files or ["monthly_strategy_audit_latest.md"],
        "summary": summary,
        "markdown": markdown,
        "pending_patch": extract_patch_from_markdown(markdown),
    }


HTML_PAGE = load_support_html()


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    return HTMLResponse(content=load_xau_dashboard_html())


@app.get("/support", response_class=HTMLResponse)
def support_page() -> HTMLResponse:
    return HTMLResponse(content=load_support_html())


@app.get("/monthly", response_class=HTMLResponse)
def monthly_audit_page() -> HTMLResponse:
    return HTMLResponse(content=load_monthly_audit_html())


@app.get("/api/boss/status")
def get_boss_status(request: Request, limit: int = 20) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        return {
            "flow_id": "BOSS",
            "enabled": False,
            "worker_alive": False,
            "active_job": None,
            "pending_jobs": [],
            "recent_reviews": [],
        }
    return boss_flow.status(limit=max(1, min(200, int(limit))))


@app.post("/api/boss/queue/{job_id}/cancel")
def cancel_boss_queued_job(job_id: str, request: Request) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    res = boss_flow.cancel_pending_job(job_id)
    if not res.get("ok"):
        code = 409 if res.get("reason") == "already_running" else 404
        raise HTTPException(
            status_code=code,
            detail=str(res.get("message") or "Không thể hủy mục hàng đợi."),
        )
    return res


async def _read_json_object_or_400(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Payload JSON không hợp lệ: {exc}") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Payload JSON bắt buộc là object (dict).")
    return body


def _optional_int_field_or_400(body: dict[str, Any], key: str, *, minimum: int | None = None) -> int | None:
    if key not in body or body[key] is None:
        return None
    raw = body[key]
    if isinstance(raw, bool):
        raise HTTPException(status_code=400, detail=f"Trường '{key}' phải là số nguyên, không nhận boolean.")
    if isinstance(raw, float) and (not math.isfinite(raw) or not raw.is_integer()):
        raise HTTPException(status_code=400, detail=f"Trường '{key}' phải là số nguyên hữu hạn không có phần lẻ.")
    try:
        val = int(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        raise HTTPException(status_code=400, detail=f"Trường '{key}' không phải số nguyên hợp lệ.") from exc
    if minimum is not None and val < minimum:
        raise HTTPException(status_code=400, detail=f"Trường '{key}' phải >= {minimum}.")
    return val


def _optional_bool_field_or_400(body: dict[str, Any], key: str) -> bool | None:
    if key not in body or body[key] is None:
        return None
    raw = body[key]
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        low = raw.strip().lower()
        if low == "true":
            return True
        if low == "false":
            return False
    raise HTTPException(status_code=400, detail=f"Trường '{key}' phải là boolean (true/false).")


@app.post("/api/boss/config")
async def update_boss_config(request: Request) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        return {"status": "error", "message": "Luồng Boss chưa được khởi tạo."}
    body = await _read_json_object_or_400(request)
    try:
        cfg = boss_flow.update_config(
            enabled=_optional_bool_field_or_400(body, "enabled"),
            model=(str(body["model"]) if body.get("model") else None),
            effort=(str(body["effort"]) if "effort" in body and body["effort"] is not None else None),
            timeout_seconds=_optional_int_field_or_400(body, "timeout_seconds", minimum=60),
            notify_telegram=_optional_bool_field_or_400(body, "notify_telegram"),
            execute_entries=_optional_bool_field_or_400(body, "execute_entries"),
            auto_execute_closes=_optional_bool_field_or_400(body, "auto_execute_closes"),
            min_close_score=_optional_int_field_or_400(body, "min_close_score", minimum=0),
            live_mode=_optional_bool_field_or_400(body, "live_mode"),
            min_score=_optional_int_field_or_400(body, "min_score", minimum=0),
            cooldown_seconds=_optional_int_field_or_400(body, "cooldown_seconds", minimum=0),
            max_open_per_symbol=_optional_int_field_or_400(body, "max_open_per_symbol", minimum=1),
            enable_break_even=_optional_bool_field_or_400(body, "enable_break_even"),
            watch_wait_bars=_optional_int_field_or_400(body, "watch_wait_bars", minimum=0),
            enable_external_positioning=_optional_bool_field_or_400(body, "enable_external_positioning"),
            max_workers=_optional_int_field_or_400(body, "max_workers", minimum=1),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"status": "ok", "config": cfg}


@app.get("/api/boss/close-reviews")
def get_boss_close_reviews(request: Request, limit: int = 30) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        return {"reviews": [], "count": 0}
    items = boss_flow.recent_close_reviews(limit=max(1, min(200, int(limit))))
    return {"reviews": items, "count": len(items)}


@app.post("/api/boss/close-reviews/{review_id}/execute")
def execute_boss_close_review(review_id: str, request: Request) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    try:
        return boss_flow.execute_close_from_review(review_id, app_state=request.app.state)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/boss/positions/{position_id}/evaluate-close")
async def api_evaluate_boss_position_close(
    position_id: str,
    request: Request,
) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    body = await _read_optional_json_dict(request)
    auto_exec = _optional_bool_field_or_400(body, "auto_execute") if "auto_execute" in body else None
    sync_flag = bool(_optional_bool_field_or_400(body, "sync")) if "sync" in body else False
    mode_val = _optional_mode_field_or_400(body, "mode")
    try:
        return await asyncio.to_thread(
            boss_flow.evaluate_position_close,
            position_id=position_id,
            flow_id="BOSS",
            mode=mode_val,
            auto_execute=auto_exec,
            sync=sync_flag,
            app_state=request.app.state,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/boss/positions/{position_id}/close")
async def api_close_boss_position(
    position_id: str,
    request: Request,
) -> dict[str, Any]:
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if boss_flow is None:
        raise HTTPException(status_code=503, detail="Luồng Boss chưa được khởi tạo.")
    body = await _read_optional_json_dict(request)
    from .paper_api import _extract_optional_close_body, _trade_data

    close_note, close_meta = _extract_optional_close_body(body)
    mode_val = _optional_mode_field_or_400(body, "mode")
    try:
        trade = await asyncio.to_thread(
            boss_flow.close_boss_position,
            position_id,
            mode=mode_val,
            close_note=close_note,
            close_meta=close_meta,
        )
        return _to_dict({"status": "closed", "trade": _trade_data(trade, close_info=close_meta)})
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/monthly-audit")
def get_monthly_audit(file: str | None = None) -> dict[str, Any]:
    return _read_monthly_audit_payload(file=file)


@app.get("/api/monthly-audit/llm-config")
def get_monthly_llm_config() -> dict[str, Any]:
    from app.llm_audit import get_public_llm_settings

    return get_public_llm_settings()


@app.post("/api/monthly-audit/llm-config")
async def update_monthly_llm_config(request: Request) -> dict[str, Any]:
    from app.llm_audit import save_llm_settings

    body = await _read_json_object_or_400(request)
    auto_val = _optional_bool_field_or_400(body, "auto_monthly_cli")
    auto_daily_val = _optional_bool_field_or_400(body, "auto_daily_cli")
    return save_llm_settings(
        model=str(body.get("model") or ""),
        auto_monthly_cli=auto_val,
        auto_daily_cli=auto_daily_val,
    )


@app.post("/api/monthly-audit/run")
async def run_monthly_audit(days: int = 30, with_ai: bool = False) -> dict[str, Any]:
    d = max(7, min(365, int(days)))
    from scripts.monthly_strategy_audit import run_and_save_audit_report

    await asyncio.to_thread(run_and_save_audit_report, days=d)
    ai_res: dict[str, Any] = {"status": "skipped", "message": "Chỉ chạy tổng hợp số liệu."}
    if with_ai:
        from app.llm_audit import run_llm_monthly_analysis

        try:
            ai_res = await asyncio.to_thread(run_llm_monthly_analysis)
        except Exception as exc:
            ai_res = {"status": "error", "message": f"Lỗi gọi agy CLI: {exc}"}
    payload = _read_monthly_audit_payload(file="monthly_strategy_audit_latest.md")
    payload["ai_result"] = ai_res
    return payload


@app.post("/api/daily-audit/run-ai")
async def run_daily_audit_ai(run_cli: bool = False) -> dict[str, Any]:
    if run_cli:
        from scripts import run_daily_ops_cli

        rc = await asyncio.to_thread(run_daily_ops_cli.main, [])
        if rc != 0:
            err_res = {
                "status": "error",
                "message": f"Pipeline CLI Daily lỗi (exit {rc}).",
            }
            return {"status": "error", "ai_result": err_res, "markdown": ""}

    from app.llm_audit import run_llm_daily_analysis

    try:
        ai_res = await asyncio.to_thread(run_llm_daily_analysis)
    except Exception as exc:
        ai_res = {"status": "error", "message": f"Lỗi gọi agy CLI: {exc}"}
    return {
        "status": ai_res.get("status", "error"),
        "ai_result": ai_res,
        "markdown": ai_res.get("markdown", ""),
    }


def _restart_uvicorn_process() -> None:
    import signal
    import subprocess
    import sys
    import time
    from .paper_store import _close_all_wal_anchors

    time.sleep(0.8)
    _set_windows_system_awake(False)
    _close_all_wal_anchors()
    root = Path(__file__).resolve().parent.parent
    host = os.getenv("RADAR_HOST", "127.0.0.1")
    port = os.getenv("RADAR_PORT", "8000")
    parent_pid = os.getpid()
    trampoline_code = (
        "import os, socket, subprocess, sys, time; "
        "ppid, host, port, root = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4]; "
        "deadline = time.monotonic() + 30.0\n"
        "while time.monotonic() < deadline:\n"
        "    alive = False\n"
        "    try:\n"
        "        os.kill(ppid, 0)\n"
        "        alive = True\n"
        "    except PermissionError:\n"
        "        alive = True\n"
        "    except OSError:\n"
        "        alive = False\n"
        "    if not alive:\n"
        "        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
        "        try:\n"
        "            s.bind((host, port))\n"
        "            s.close()\n"
        "            break\n"
        "        except OSError:\n"
        "            try:\n"
        "                s.close()\n"
        "            except OSError:\n"
        "                pass\n"
        "    time.sleep(0.2)\n"
        "flags = 0\n"
        "if os.name == 'nt':\n"
        "    flags = getattr(subprocess, 'CREATE_NEW_PROCESS_GROUP', 0) | getattr(subprocess, 'DETACHED_PROCESS', 0)\n"
        "subprocess.Popen([sys.executable, '-m', 'uvicorn', 'app.main:app', '--host', host, '--port', str(port)], cwd=root, creationflags=flags, close_fds=True)\n"
    )
    cmd = [sys.executable, "-c", trampoline_code, str(parent_pid), host, str(port), str(root)]
    flags = 0
    if os.name == "nt":
        flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "DETACHED_PROCESS", 0)
    subprocess.Popen(cmd, cwd=str(root), creationflags=flags, close_fds=True)
    os.kill(parent_pid, getattr(signal, "SIGTERM", signal.SIGINT))


@app.post("/api/monthly-audit/approve")
async def approve_monthly_audit_patch(request: Request) -> dict[str, Any]:
    import threading
    from app.llm_audit import apply_monthly_patch

    body = await _read_json_object_or_400(request)
    patch = body.get("patch")
    if not isinstance(patch, dict):
        raise HTTPException(status_code=400, detail="Thiếu dữ liệu patch hợp lệ.")

    res = apply_monthly_patch(patch, app_state=request.app.state)
    restart_opt = _optional_bool_field_or_400(body, "restart")
    should_restart = True if restart_opt is None else restart_opt
    if should_restart:
        threading.Thread(target=_restart_uvicorn_process, daemon=True).start()
    res["restarting"] = should_restart
    return res


@app.get("/classic", response_class=HTMLResponse)
async def classic_redirect() -> Response:
    return RedirectResponse(url="/support", status_code=307)

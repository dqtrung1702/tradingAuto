from __future__ import annotations

import atexit
from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from typing import Any, Iterator, Literal, Sequence

from .paper_trading import (
    PaperAccount,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
)


_POSITION_COLUMNS = (
    "position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
    "opened_at_msc, margin_used"
)


def _is_supported_position_origin(origin: str) -> bool:
    if not isinstance(origin, str):
        return False
    if origin in ("manual", "auto_smc", "flow_BOSS"):
        return True
    if origin.startswith(("auto_l", "auto_b", "auto_j", "auto_t", "auto_u", "auto_o", "auto_x", "auto_e", "auto_g")) and origin[6:].isdigit():
        return True
    return False


@dataclass(frozen=True)
class PaperAutoState:
    enabled: bool
    setup_json: str | None
    baseline_date: str | None
    baseline_equity: Decimal | None
    strategy_mode: Literal["smc"] = "smc"
    timeframe_preset: str = "3m_9m_1h"
    trigger_tf: str = "3min"
    setup_tf: str = "9min"
    macro_tf: str = "1h"
    displacement_mult: float = 0.5
    bypass_daily_loss: bool = False
    buffer_atr_mult: float = 0.8
    swing_left: int = 2
    max_penetration_atr: float = 1.0
    min_wick_body_ratio: float = 1.2
    eqh_tolerance_atr: float = 0.12
    l2_enabled: bool = True
    l2_timeframe_preset: str = "3m_9m_1h"
    l2_trigger_tf: str = "3min"
    l2_setup_tf: str = "9min"
    l2_macro_tf: str = "1h"
    l2_buffer_atr_mult: float = 0.8
    l2_swing_left: int = 2
    l2_min_penetration_atr: float = 0.025
    l2_primary_rr: float = 1.6
    l2_min_opposing_rr: float = 1.3
    l2_max_opposing_rr: float = 2.0
    l2_min_pool_score: float | None = None
    l2_allow_counter_setup: bool | None = None
    l2_live_mode: bool | None = None
    l1_live_mode: bool | None = None
    primary_rr: float | None = None
    max_chase_atr: float | None = None
    max_mss_body_atr: float | None = None
    l1_sl_min_dist: float | None = None
    l1_sl_max_dist: float | None = None
    l1_tp_floor: float | None = None
    l1_tp_ceiling: float | None = None
    l1_max_sl_atr: float | None = None
    l1_max_sl_chase_atr: float | None = None
    l1_ob_only: bool | None = None
    l1_align_setup: bool | None = None
    l1_london_ny_only: bool | None = None
    l2_sl_min_dist: float | None = None
    l2_sl_max_dist: float | None = None
    l2_tp_floor: float | None = None
    l2_tp_ceiling: float | None = None
    l2_max_sl_atr: float | None = None
    l2_max_sl_chase_atr: float | None = None
    l2_exclude_htf_swing: bool | None = None


_L2_AUTO_STATE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("l2_enabled", "INTEGER NOT NULL DEFAULT 1"),
    ("l2_timeframe_preset", "TEXT NOT NULL DEFAULT '3m_9m_1h'"),
    ("l2_trigger_tf", "TEXT NOT NULL DEFAULT '3min'"),
    ("l2_setup_tf", "TEXT NOT NULL DEFAULT '9min'"),
    ("l2_macro_tf", "TEXT NOT NULL DEFAULT '1h'"),
    ("l2_buffer_atr_mult", "REAL NOT NULL DEFAULT 0.8"),
    ("l2_swing_left", "INTEGER NOT NULL DEFAULT 2"),
    ("l2_min_penetration_atr", "REAL NOT NULL DEFAULT 0.025"),
    ("l2_primary_rr", "REAL NOT NULL DEFAULT 1.6"),
    ("l2_min_opposing_rr", "REAL NOT NULL DEFAULT 1.3"),
    ("l2_max_opposing_rr", "REAL NOT NULL DEFAULT 2.0"),
    ("l2_min_pool_score", "REAL"),
    ("l2_allow_counter_setup", "INTEGER"),
    ("l2_live_mode", "INTEGER"),
    ("l1_live_mode", "INTEGER"),
    ("primary_rr", "REAL"),
    ("max_chase_atr", "REAL"),
    ("max_mss_body_atr", "REAL"),
    ("l1_sl_min_dist", "REAL"),
    ("l1_sl_max_dist", "REAL"),
    ("l1_tp_floor", "REAL"),
    ("l1_tp_ceiling", "REAL"),
    ("l1_max_sl_atr", "REAL"),
    ("l1_max_sl_chase_atr", "REAL"),
    ("l1_ob_only", "INTEGER"),
    ("l1_align_setup", "INTEGER"),
    ("l1_london_ny_only", "INTEGER"),
    ("l2_sl_min_dist", "REAL"),
    ("l2_sl_max_dist", "REAL"),
    ("l2_tp_floor", "REAL"),
    ("l2_tp_ceiling", "REAL"),
    ("l2_max_sl_atr", "REAL"),
    ("l2_max_sl_chase_atr", "REAL"),
    ("l2_exclude_htf_swing", "INTEGER"),
)

_AUTO_STATE_COMMON_COLS: tuple[str, ...] = (
    "enabled",
    "setup_json",
    "baseline_date",
    "baseline_equity",
    "strategy_mode",
    "timeframe_preset",
    "trigger_tf",
    "setup_tf",
    "macro_tf",
    "displacement_mult",
    "bypass_daily_loss",
    "buffer_atr_mult",
    "swing_left",
    "max_penetration_atr",
    "min_wick_body_ratio",
    "eqh_tolerance_atr",
    "l2_enabled",
    "l2_timeframe_preset",
    "l2_trigger_tf",
    "l2_setup_tf",
    "l2_macro_tf",
    "l2_buffer_atr_mult",
    "l2_swing_left",
    "l2_min_penetration_atr",
    "l2_primary_rr",
    "l2_min_opposing_rr",
    "l2_max_opposing_rr",
    "l2_min_pool_score",
    "l2_allow_counter_setup",
    "l2_live_mode",
    "l1_live_mode",
    "primary_rr",
    "max_chase_atr",
    "max_mss_body_atr",
    "l1_sl_min_dist",
    "l1_sl_max_dist",
    "l1_tp_floor",
    "l1_tp_ceiling",
    "l1_max_sl_atr",
    "l1_max_sl_chase_atr",
    "l1_ob_only",
    "l1_align_setup",
    "l1_london_ny_only",
    "l2_sl_min_dist",
    "l2_sl_max_dist",
    "l2_tp_floor",
    "l2_tp_ceiling",
    "l2_max_sl_atr",
    "l2_max_sl_chase_atr",
    "l2_exclude_htf_swing",
)


def _ensure_l2_auto_state_columns(
    connection: sqlite3.Connection,
    table_name: str,
    existing_cols: set[str],
) -> None:
    first_l2_migration = "l2_trigger_tf" not in existing_cols
    for col_name, col_def in _L2_AUTO_STATE_COLUMNS:
        if col_name not in existing_cols:
            connection.execute(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
    if first_l2_migration and {"trigger_tf", "setup_tf", "macro_tf"}.issubset(existing_cols):
        connection.execute(
            f"""
            UPDATE {table_name}
            SET l2_timeframe_preset = timeframe_preset,
                l2_trigger_tf = trigger_tf,
                l2_setup_tf = setup_tf,
                l2_macro_tf = macro_tf,
                l2_buffer_atr_mult = buffer_atr_mult,
                l2_swing_left = swing_left
            """
        )


_WAL_ANCHORS: dict[str, sqlite3.Connection] = {}
_WAL_ANCHORS_LOCK = threading.RLock()


_LIFECYCLE_DDL = """
CREATE TABLE IF NOT EXISTS paper_position_lifecycle (
    position_id TEXT PRIMARY KEY,
    initial_volume TEXT,
    partial_volume TEXT NOT NULL DEFAULT '0',
    partial_realized_pnl TEXT NOT NULL DEFAULT '0',
    partial_exit_value TEXT NOT NULL DEFAULT '0',
    partial_closed_at_msc INTEGER,
    partial_tp_done INTEGER NOT NULL DEFAULT 0,
    tp_extensions INTEGER NOT NULL DEFAULT 0,
    defensive_locked INTEGER NOT NULL DEFAULT 0,
    initial_risk TEXT
)
"""

_CLOSE_NOTES_DDL = """
CREATE TABLE IF NOT EXISTS paper_trade_close_notes (
    position_id TEXT PRIMARY KEY,
    close_source TEXT NOT NULL DEFAULT 'manual',
    close_reason_code TEXT,
    close_note TEXT NOT NULL,
    ai_score REAL,
    review_id TEXT,
    model TEXT,
    closed_at_msc INTEGER NOT NULL
)
"""


def _close_all_wal_anchors() -> None:
    with _WAL_ANCHORS_LOCK:
        for conn in list(_WAL_ANCHORS.values()):
            try:
                conn.close()
            except Exception:
                pass
        _WAL_ANCHORS.clear()


atexit.register(_close_all_wal_anchors)


class PaperStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

    def _ensure_wal_anchor(self) -> None:
        if self.db_path == Path(":memory:"):
            return
        try:
            resolved = str(self.db_path.resolve())
            tmp_root = str(Path(tempfile.gettempdir()).resolve())
            if resolved.lower().startswith(tmp_root.lower()):
                return
            with _WAL_ANCHORS_LOCK:
                if resolved not in _WAL_ANCHORS:
                    anchor = sqlite3.connect(resolved, timeout=15, isolation_level=None, check_same_thread=False)
                    anchor.execute("PRAGMA journal_mode = WAL")
                    anchor.execute("PRAGMA wal_autocheckpoint = 1000")
                    _WAL_ANCHORS[resolved] = anchor
        except Exception:
            pass

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        if self.db_path != Path(":memory:"):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            if self.db_path.exists():
                self._ensure_wal_anchor()
        connection = sqlite3.connect(self.db_path, timeout=15, isolation_level=None)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            if self.db_path != Path(":memory:"):
                connection.execute("PRAGMA synchronous = NORMAL")
            yield connection
        except Exception:
            if connection.in_transaction:
                try:
                    connection.rollback()
                except sqlite3.Error:
                    pass
            raise
        finally:
            connection.close()

    def initialize(
        self,
        initial_balance: Decimal = Decimal("500"),
        leverage: int = 200,
        currency: str = "USD",
    ) -> None:
        with _WAL_ANCHORS_LOCK:
            self._initialize_impl(
                initial_balance=initial_balance,
                leverage=leverage,
                currency=currency,
            )

    def _initialize_impl(
        self,
        initial_balance: Decimal = Decimal("500"),
        leverage: int = 200,
        currency: str = "USD",
    ) -> None:
        _require_positive_decimal(initial_balance, "Initial balance")
        if isinstance(leverage, bool) or not isinstance(leverage, int) or leverage <= 0:
            raise PaperTradingError("Virtual leverage must be a positive integer.")
        ccy_norm = str(currency or "USD").strip().upper() or "USD"

        with self._connection() as connection:
            if self.db_path != Path(":memory:"):
                connection.execute("PRAGMA journal_mode = WAL")
                self._ensure_wal_anchor()
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_account (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        balance TEXT NOT NULL,
                        leverage TEXT NOT NULL,
                        currency TEXT NOT NULL DEFAULT 'USD'
                    )
                    """
                )
                account_cols = {
                    row["name"]
                    for row in connection.execute("PRAGMA table_info(paper_account)").fetchall()
                }
                if "currency" not in account_cols:
                    connection.execute(
                        "ALTER TABLE paper_account ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD'"
                    )
                    is_isolated_db = (
                        self.db_path != Path(":memory:")
                        and self.db_path.name.strip().lower() != "paper_trading.sqlite3"
                    )
                    if is_isolated_db:
                        connection.execute(
                            "UPDATE paper_account SET currency = 'USC' WHERE id = 1 AND CAST(balance AS REAL) >= 500.0"
                        )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS open_positions (
                        position_id TEXT PRIMARY KEY,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
                        volume TEXT NOT NULL,
                        entry_price TEXT NOT NULL,
                        stop_loss TEXT NOT NULL,
                        take_profit TEXT NOT NULL,
                        opened_at_msc INTEGER NOT NULL,
                        margin_used TEXT NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS closed_trades (
                        position_id TEXT PRIMARY KEY,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
                        volume TEXT NOT NULL,
                        entry_price TEXT NOT NULL,
                        stop_loss TEXT NOT NULL,
                        take_profit TEXT NOT NULL,
                        opened_at_msc INTEGER NOT NULL,
                        margin_used TEXT NOT NULL,
                        exit_price TEXT NOT NULL,
                        closed_at_msc INTEGER NOT NULL,
                        reason TEXT NOT NULL CHECK (reason IN ('manual', 'stop_loss', 'take_profit')),
                        realized_pnl TEXT NOT NULL,
                        pnl_currency TEXT
                    )
                    """
                )
                closed_cols = {
                    row["name"]
                    for row in connection.execute("PRAGMA table_info(closed_trades)").fetchall()
                }
                if "pnl_currency" not in closed_cols:
                    connection.execute("ALTER TABLE closed_trades ADD COLUMN pnl_currency TEXT")
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS tick_cursors (
                        symbol TEXT PRIMARY KEY,
                        cursor TEXT NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_auto_state (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
                        setup_json TEXT,
                        baseline_date TEXT,
                        baseline_equity TEXT,
                        strategy_mode TEXT NOT NULL DEFAULT 'smc'
                            CHECK (strategy_mode IN ('smc', 'scalp_9m_3m'))
                    )
                    """
                )
                auto_state_columns = {
                    row["name"]
                    for row in connection.execute(
                        "PRAGMA table_info(paper_auto_state)"
                    ).fetchall()
                }
                if "strategy_mode" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN strategy_mode TEXT NOT NULL DEFAULT 'smc'"
                    )
                if "timeframe_preset" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN timeframe_preset TEXT NOT NULL DEFAULT '3m_9m_1h'"
                    )
                if "trigger_tf" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN trigger_tf TEXT NOT NULL DEFAULT '3min'"
                    )
                if "setup_tf" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN setup_tf TEXT NOT NULL DEFAULT '9min'"
                    )
                if "macro_tf" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN macro_tf TEXT NOT NULL DEFAULT '1h'"
                    )
                if "displacement_mult" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN displacement_mult REAL NOT NULL DEFAULT 0.5"
                    )
                if "bypass_daily_loss" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN bypass_daily_loss INTEGER NOT NULL DEFAULT 0"
                    )
                if "buffer_atr_mult" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN buffer_atr_mult REAL NOT NULL DEFAULT 0.8"
                    )
                if "swing_left" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN swing_left INTEGER NOT NULL DEFAULT 2"
                    )
                if "max_penetration_atr" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN max_penetration_atr REAL NOT NULL DEFAULT 1.0"
                    )
                if "min_wick_body_ratio" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN min_wick_body_ratio REAL NOT NULL DEFAULT 1.2"
                    )
                if "eqh_tolerance_atr" not in auto_state_columns:
                    connection.execute(
                        "ALTER TABLE paper_auto_state ADD COLUMN eqh_tolerance_atr REAL NOT NULL DEFAULT 0.12"
                    )
                _ensure_l2_auto_state_columns(connection, "paper_auto_state", auto_state_columns)
                connection.execute(
                    """
                    INSERT OR IGNORE INTO paper_auto_state (
                        id, enabled, setup_json, baseline_date, baseline_equity,
                        strategy_mode, timeframe_preset, trigger_tf, setup_tf, macro_tf, displacement_mult, bypass_daily_loss,
                        buffer_atr_mult, swing_left, max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr,
                        l2_enabled, l2_timeframe_preset, l2_trigger_tf, l2_setup_tf, l2_macro_tf,
                        l2_buffer_atr_mult, l2_swing_left, l2_min_penetration_atr,
                        l2_primary_rr, l2_min_opposing_rr, l2_max_opposing_rr,
                        l2_min_pool_score, l2_allow_counter_setup, l2_live_mode, l1_live_mode
                    ) VALUES (1, 0, NULL, NULL, NULL, 'smc', '3m_9m_1h', '3min', '9min', '1h', 0.5, 0, 0.8, 2, 1.0, 1.2, 0.12, 1, '3m_9m_1h', '3min', '9min', '1h', 0.8, 2, 0.025, 1.6, 1.3, 2.0, NULL, NULL, NULL, NULL)
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_symbol_auto_state (
                        symbol TEXT PRIMARY KEY,
                        enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
                        setup_json TEXT,
                        baseline_date TEXT,
                        baseline_equity TEXT,
                        strategy_mode TEXT NOT NULL DEFAULT 'smc'
                            CHECK (strategy_mode IN ('smc', 'scalp_9m_3m')),
                        timeframe_preset TEXT NOT NULL DEFAULT '3m_9m_1h',
                        trigger_tf TEXT NOT NULL DEFAULT '3min',
                        setup_tf TEXT NOT NULL DEFAULT '9min',
                        macro_tf TEXT NOT NULL DEFAULT '1h',
                        displacement_mult REAL NOT NULL DEFAULT 0.5,
                        bypass_daily_loss INTEGER NOT NULL DEFAULT 0,
                        buffer_atr_mult REAL NOT NULL DEFAULT 0.8,
                        swing_left INTEGER NOT NULL DEFAULT 2,
                        max_penetration_atr REAL NOT NULL DEFAULT 1.0,
                        min_wick_body_ratio REAL NOT NULL DEFAULT 1.2,
                        eqh_tolerance_atr REAL NOT NULL DEFAULT 0.12,
                        l2_enabled INTEGER NOT NULL DEFAULT 1,
                        l2_timeframe_preset TEXT NOT NULL DEFAULT '3m_9m_1h',
                        l2_trigger_tf TEXT NOT NULL DEFAULT '3min',
                        l2_setup_tf TEXT NOT NULL DEFAULT '9min',
                        l2_macro_tf TEXT NOT NULL DEFAULT '1h',
                        l2_buffer_atr_mult REAL NOT NULL DEFAULT 0.8,
                        l2_swing_left INTEGER NOT NULL DEFAULT 2,
                        l2_min_penetration_atr REAL NOT NULL DEFAULT 0.025,
                        l2_primary_rr REAL NOT NULL DEFAULT 1.6,
                        l2_min_opposing_rr REAL NOT NULL DEFAULT 1.3,
                        l2_max_opposing_rr REAL NOT NULL DEFAULT 2.0,
                        l2_min_pool_score REAL,
                        l2_allow_counter_setup INTEGER,
                        l2_live_mode INTEGER,
                        l1_live_mode INTEGER
                    )
                    """
                )
                symbol_auto_columns = {
                    row["name"]
                    for row in connection.execute(
                        "PRAGMA table_info(paper_symbol_auto_state)"
                    ).fetchall()
                }
                if "buffer_atr_mult" not in symbol_auto_columns:
                    connection.execute(
                        "ALTER TABLE paper_symbol_auto_state ADD COLUMN buffer_atr_mult REAL NOT NULL DEFAULT 0.8"
                    )
                if "swing_left" not in symbol_auto_columns:
                    connection.execute(
                        "ALTER TABLE paper_symbol_auto_state ADD COLUMN swing_left INTEGER NOT NULL DEFAULT 2"
                    )
                if "max_penetration_atr" not in symbol_auto_columns:
                    connection.execute(
                        "ALTER TABLE paper_symbol_auto_state ADD COLUMN max_penetration_atr REAL NOT NULL DEFAULT 1.0"
                    )
                if "min_wick_body_ratio" not in symbol_auto_columns:
                    connection.execute(
                        "ALTER TABLE paper_symbol_auto_state ADD COLUMN min_wick_body_ratio REAL NOT NULL DEFAULT 1.2"
                    )
                if "eqh_tolerance_atr" not in symbol_auto_columns:
                    connection.execute(
                        "ALTER TABLE paper_symbol_auto_state ADD COLUMN eqh_tolerance_atr REAL NOT NULL DEFAULT 0.12"
                    )
                _ensure_l2_auto_state_columns(connection, "paper_symbol_auto_state", symbol_auto_columns)
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_selected_symbol (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        symbol TEXT NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_position_owners (
                        position_id TEXT PRIMARY KEY,
                        origin TEXT NOT NULL,
                        cycle_id TEXT,
                        fill_index INTEGER
                    )
                    """
                )
                owners_sql_row = connection.execute(
                    "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'paper_position_owners'"
                ).fetchone()
                if owners_sql_row and "origin IN ('manual', 'auto_smc', 'auto_scalp')" in str(owners_sql_row["sql"] or ""):
                    connection.execute(
                        """
                        CREATE TABLE paper_position_owners_v2 (
                            position_id TEXT PRIMARY KEY,
                            origin TEXT NOT NULL,
                            cycle_id TEXT,
                            fill_index INTEGER
                        )
                        """
                    )
                    connection.execute(
                        """
                        INSERT INTO paper_position_owners_v2 (position_id, origin, cycle_id, fill_index)
                        SELECT position_id, origin, cycle_id, fill_index FROM paper_position_owners
                        """
                    )
                    connection.execute("DROP TABLE paper_position_owners")
                    connection.execute("ALTER TABLE paper_position_owners_v2 RENAME TO paper_position_owners")
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS experimental_flow_configs (
                        flow_id TEXT PRIMARY KEY,
                        config_json TEXT NOT NULL,
                        updated_at_msc INTEGER NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS live_session_checkpoints (
                        boundary_msc INTEGER NOT NULL,
                        account_login INTEGER NOT NULL DEFAULT 0,
                        checkpoint_key TEXT NOT NULL,
                        account_currency TEXT NOT NULL DEFAULT 'USD',
                        balance TEXT NOT NULL,
                        equity TEXT NOT NULL,
                        recorded_at_msc INTEGER NOT NULL,
                        source TEXT NOT NULL DEFAULT 'realtime',
                        PRIMARY KEY (boundary_msc, account_login)
                    )
                    """
                )
                connection.execute(_LIFECYCLE_DDL)
                connection.execute(_CLOSE_NOTES_DDL)
                account = connection.execute(
                    "SELECT id FROM paper_account WHERE id = 1"
                ).fetchone()
                if account is None:
                    connection.execute(
                        "INSERT INTO paper_account (id, balance, leverage, currency) VALUES (1, ?, ?, ?)",
                        (str(initial_balance), str(leverage), ccy_norm),
                    )
                connection.execute(
                    "CREATE INDEX IF NOT EXISTS idx_closed_trades_closed_at ON closed_trades(closed_at_msc)"
                )
                connection.execute(
                    "CREATE INDEX IF NOT EXISTS idx_closed_trades_opened_at ON closed_trades(opened_at_msc)"
                )
                connection.execute(
                    "CREATE INDEX IF NOT EXISTS idx_open_positions_opened_at ON open_positions(opened_at_msc)"
                )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def get_account(self) -> PaperAccount:
        with self._connection() as connection:
            cols = {
                r["name"]
                for r in connection.execute("PRAGMA table_info(paper_account)").fetchall()
            }
            if "currency" in cols:
                row = connection.execute(
                    "SELECT balance, leverage, currency FROM paper_account WHERE id = 1"
                ).fetchone()
            else:
                row = connection.execute(
                    "SELECT balance, leverage FROM paper_account WHERE id = 1"
                ).fetchone()
        if row is None:
            raise PaperTradingError("Paper trading account has not been initialized.")
        ccy_val = (
            str(row["currency"] or "USD").strip().upper()
            if "currency" in row.keys() and row["currency"]
            else "USD"
        )
        return PaperAccount(
            balance=Decimal(row["balance"]),
            leverage=Decimal(row["leverage"]),
            currency=ccy_val or "USD",
        )

    def get_open_positions(self) -> list[PaperPosition]:
        with self._connection() as connection:
            rows = connection.execute(
                f"SELECT {_POSITION_COLUMNS} FROM open_positions ORDER BY opened_at_msc, position_id"
            ).fetchall()
        return [_position_from_row(row) for row in rows]

    def get_auto_fills_opened_since(
        self,
        opened_at_msc: int,
        *,
        origin: str = "auto_smc",
    ) -> int:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT COUNT(*) AS count
                FROM (
                    SELECT positions.position_id
                    FROM open_positions AS positions
                    JOIN paper_position_owners AS owners USING (position_id)
                    WHERE positions.opened_at_msc >= ?
                      AND owners.origin = ?
                    UNION ALL
                    SELECT trades.position_id
                    FROM closed_trades AS trades
                    JOIN paper_position_owners AS owners USING (position_id)
                    WHERE trades.opened_at_msc >= ?
                      AND owners.origin = ?
                )
                """,
                (opened_at_msc, origin, opened_at_msc, origin),
            ).fetchone()
        return int(row["count"])

    def get_position_origin(
        self, position_id: str
    ) -> str:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT origin FROM paper_position_owners WHERE position_id = ?
                UNION ALL
                SELECT 'legacy' AS origin FROM open_positions WHERE position_id = ?
                UNION ALL
                SELECT 'legacy' AS origin FROM closed_trades WHERE position_id = ?
                LIMIT 1
                """,
                (position_id, position_id, position_id),
            ).fetchone()
        if row is None:
            raise PaperTradingError("Position was not found.")
        return row["origin"]

    def get_position_origins_bulk(
        self, position_ids: Sequence[str]
    ) -> dict[str, str]:
        unique_ids = [str(pid) for pid in dict.fromkeys(position_ids) if pid]
        if not unique_ids:
            return {}
        chunk_size = 400
        out: dict[str, str] = {}
        with self._connection() as connection:
            for start in range(0, len(unique_ids), chunk_size):
                batch = unique_ids[start : start + chunk_size]
                placeholders = ",".join("?" for _ in batch)
                owner_rows = connection.execute(
                    f"SELECT position_id, origin FROM paper_position_owners WHERE position_id IN ({placeholders})",
                    tuple(batch),
                ).fetchall()
                for r in owner_rows:
                    out[str(r["position_id"])] = str(r["origin"])
            missing = [pid for pid in unique_ids if pid not in out]
            for start in range(0, len(missing), chunk_size):
                miss_batch = missing[start : start + chunk_size]
                miss_ph = ",".join("?" for _ in miss_batch)
                leg_rows = connection.execute(
                    f"""
                    SELECT position_id FROM open_positions WHERE position_id IN ({miss_ph})
                    UNION
                    SELECT position_id FROM closed_trades WHERE position_id IN ({miss_ph})
                    """,
                    tuple(miss_batch) + tuple(miss_batch),
                ).fetchall()
                for r in leg_rows:
                    out[str(r["position_id"])] = "legacy"
        return out

    def get_history(self, limit: int = 100) -> list[PaperTrade]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("History limit must be a positive integer.")
        with self._connection() as connection:
            ct_cols = {
                str(r["name"])
                for r in connection.execute("PRAGMA table_info(closed_trades)").fetchall()
            }
            ccy_sel = ", pnl_currency" if "pnl_currency" in ct_cols else ""
            rows = connection.execute(
                f"SELECT position_id, symbol, side, volume, entry_price, stop_loss, "
                f"take_profit, opened_at_msc, margin_used, exit_price, "
                f"closed_at_msc, reason, realized_pnl{ccy_sel} "
                f"FROM closed_trades ORDER BY closed_at_msc DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [_trade_from_row(row) for row in rows]

    def get_history_closed_since(self, closed_at_msc: int) -> list[PaperTrade]:
        with self._connection() as connection:
            ct_cols = {
                str(r["name"])
                for r in connection.execute("PRAGMA table_info(closed_trades)").fetchall()
            }
            ccy_sel = ", pnl_currency" if "pnl_currency" in ct_cols else ""
            rows = connection.execute(
                f"SELECT position_id, symbol, side, volume, entry_price, stop_loss, "
                f"take_profit, opened_at_msc, margin_used, exit_price, "
                f"closed_at_msc, reason, realized_pnl{ccy_sel} "
                f"FROM closed_trades WHERE closed_at_msc >= ? ORDER BY closed_at_msc, rowid",
                (closed_at_msc,),
            ).fetchall()
        return [_trade_from_row(row) for row in rows]

    def get_positions_active_at(self, timestamp_msc: int) -> list[PaperPosition]:
        with self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT {_POSITION_COLUMNS}
                FROM open_positions
                WHERE opened_at_msc <= ?
                UNION ALL
                SELECT {_POSITION_COLUMNS}
                FROM closed_trades
                WHERE opened_at_msc <= ? AND closed_at_msc > ?
                ORDER BY opened_at_msc, position_id
                """,
                (timestamp_msc, timestamp_msc, timestamp_msc),
            ).fetchall()
        return [_position_from_row(row) for row in rows]

    def has_symbol_auto_state(self, symbol: str) -> bool:
        sym_clean = str(symbol or "").strip()
        if not sym_clean:
            return False
        with self._connection() as connection:
            row = connection.execute(
                "SELECT 1 FROM paper_symbol_auto_state WHERE LOWER(symbol) = LOWER(?) LIMIT 1",
                (sym_clean,),
            ).fetchone()
        return row is not None

    def get_auto_state(self, symbol: str | None = None) -> PaperAutoState:
        with self._connection() as connection:
            row = None
            if symbol and symbol.strip():
                sym_clean = symbol.strip()
                row = connection.execute(
                    "SELECT * FROM paper_symbol_auto_state WHERE LOWER(symbol) = LOWER(?)",
                    (sym_clean,),
                ).fetchone()
                if row is None:
                    row = connection.execute(
                        "SELECT * FROM paper_auto_state WHERE id = 1"
                    ).fetchone()
            else:
                row = connection.execute(
                    "SELECT * FROM paper_auto_state WHERE id = 1"
                ).fetchone()
        if row is None:
            return PaperAutoState(False, None, None, None)
        equity = row["baseline_equity"]
        cols = row.keys()
        trig_tf = row["trigger_tf"] if "trigger_tf" in cols and row["trigger_tf"] else "3min"
        setup_tf = row["setup_tf"] if "setup_tf" in cols and row["setup_tf"] else "9min"
        macro_tf = row["macro_tf"] if "macro_tf" in cols and row["macro_tf"] else "1h"
        preset = row["timeframe_preset"] if "timeframe_preset" in cols and row["timeframe_preset"] else "3m_9m_1h"
        buf_mult = float(row["buffer_atr_mult"]) if "buffer_atr_mult" in cols and row["buffer_atr_mult"] is not None else 0.8
        sw_left = int(row["swing_left"]) if "swing_left" in cols and row["swing_left"] is not None else 2
        return PaperAutoState(
            enabled=bool(row["enabled"]),
            setup_json=row["setup_json"],
            baseline_date=row["baseline_date"],
            baseline_equity=None if equity is None else Decimal(equity),
            strategy_mode=row["strategy_mode"] if "strategy_mode" in cols else "smc",
            timeframe_preset=preset,
            trigger_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            displacement_mult=float(row["displacement_mult"]) if "displacement_mult" in cols and row["displacement_mult"] is not None else 0.5,
            bypass_daily_loss=bool(row["bypass_daily_loss"]) if "bypass_daily_loss" in cols and row["bypass_daily_loss"] is not None else False,
            buffer_atr_mult=buf_mult,
            swing_left=sw_left,
            max_penetration_atr=float(row["max_penetration_atr"]) if "max_penetration_atr" in cols and row["max_penetration_atr"] is not None else 1.0,
            min_wick_body_ratio=float(row["min_wick_body_ratio"]) if "min_wick_body_ratio" in cols and row["min_wick_body_ratio"] is not None else 1.2,
            eqh_tolerance_atr=float(row["eqh_tolerance_atr"]) if "eqh_tolerance_atr" in cols and row["eqh_tolerance_atr"] is not None else 0.12,
            l2_enabled=bool(row["l2_enabled"]) if "l2_enabled" in cols and row["l2_enabled"] is not None else True,
            l2_timeframe_preset=row["l2_timeframe_preset"] if "l2_timeframe_preset" in cols and row["l2_timeframe_preset"] else preset,
            l2_trigger_tf=row["l2_trigger_tf"] if "l2_trigger_tf" in cols and row["l2_trigger_tf"] else trig_tf,
            l2_setup_tf=row["l2_setup_tf"] if "l2_setup_tf" in cols and row["l2_setup_tf"] else setup_tf,
            l2_macro_tf=row["l2_macro_tf"] if "l2_macro_tf" in cols and row["l2_macro_tf"] else macro_tf,
            l2_buffer_atr_mult=float(row["l2_buffer_atr_mult"]) if "l2_buffer_atr_mult" in cols and row["l2_buffer_atr_mult"] is not None else buf_mult,
            l2_swing_left=int(row["l2_swing_left"]) if "l2_swing_left" in cols and row["l2_swing_left"] is not None else sw_left,
            l2_min_penetration_atr=float(row["l2_min_penetration_atr"]) if "l2_min_penetration_atr" in cols and row["l2_min_penetration_atr"] is not None else 0.025,
            l2_primary_rr=float(row["l2_primary_rr"]) if "l2_primary_rr" in cols and row["l2_primary_rr"] is not None else 1.6,
            l2_min_opposing_rr=float(row["l2_min_opposing_rr"]) if "l2_min_opposing_rr" in cols and row["l2_min_opposing_rr"] is not None else 1.3,
            l2_max_opposing_rr=float(row["l2_max_opposing_rr"]) if "l2_max_opposing_rr" in cols and row["l2_max_opposing_rr"] is not None else 2.0,
            l2_min_pool_score=float(row["l2_min_pool_score"]) if "l2_min_pool_score" in cols and row["l2_min_pool_score"] is not None else None,
            l2_allow_counter_setup=bool(row["l2_allow_counter_setup"]) if "l2_allow_counter_setup" in cols and row["l2_allow_counter_setup"] is not None else None,
            l2_live_mode=bool(row["l2_live_mode"]) if "l2_live_mode" in cols and row["l2_live_mode"] is not None else None,
            l1_live_mode=bool(row["l1_live_mode"]) if "l1_live_mode" in cols and row["l1_live_mode"] is not None else None,
            primary_rr=float(row["primary_rr"]) if "primary_rr" in cols and row["primary_rr"] is not None else None,
            max_chase_atr=float(row["max_chase_atr"]) if "max_chase_atr" in cols and row["max_chase_atr"] is not None else None,
            max_mss_body_atr=float(row["max_mss_body_atr"]) if "max_mss_body_atr" in cols and row["max_mss_body_atr"] is not None else None,
            l1_sl_min_dist=float(row["l1_sl_min_dist"]) if "l1_sl_min_dist" in cols and row["l1_sl_min_dist"] is not None else None,
            l1_sl_max_dist=float(row["l1_sl_max_dist"]) if "l1_sl_max_dist" in cols and row["l1_sl_max_dist"] is not None else None,
            l1_tp_floor=float(row["l1_tp_floor"]) if "l1_tp_floor" in cols and row["l1_tp_floor"] is not None else None,
            l1_tp_ceiling=float(row["l1_tp_ceiling"]) if "l1_tp_ceiling" in cols and row["l1_tp_ceiling"] is not None else None,
            l1_max_sl_atr=float(row["l1_max_sl_atr"]) if "l1_max_sl_atr" in cols and row["l1_max_sl_atr"] is not None else None,
            l1_max_sl_chase_atr=float(row["l1_max_sl_chase_atr"]) if "l1_max_sl_chase_atr" in cols and row["l1_max_sl_chase_atr"] is not None else None,
            l1_ob_only=bool(row["l1_ob_only"]) if "l1_ob_only" in cols and row["l1_ob_only"] is not None else None,
            l1_align_setup=bool(row["l1_align_setup"]) if "l1_align_setup" in cols and row["l1_align_setup"] is not None else None,
            l1_london_ny_only=bool(row["l1_london_ny_only"]) if "l1_london_ny_only" in cols and row["l1_london_ny_only"] is not None else None,
            l2_sl_min_dist=float(row["l2_sl_min_dist"]) if "l2_sl_min_dist" in cols and row["l2_sl_min_dist"] is not None else None,
            l2_sl_max_dist=float(row["l2_sl_max_dist"]) if "l2_sl_max_dist" in cols and row["l2_sl_max_dist"] is not None else None,
            l2_tp_floor=float(row["l2_tp_floor"]) if "l2_tp_floor" in cols and row["l2_tp_floor"] is not None else None,
            l2_tp_ceiling=float(row["l2_tp_ceiling"]) if "l2_tp_ceiling" in cols and row["l2_tp_ceiling"] is not None else None,
            l2_max_sl_atr=float(row["l2_max_sl_atr"]) if "l2_max_sl_atr" in cols and row["l2_max_sl_atr"] is not None else None,
            l2_max_sl_chase_atr=float(row["l2_max_sl_chase_atr"]) if "l2_max_sl_chase_atr" in cols and row["l2_max_sl_chase_atr"] is not None else None,
            l2_exclude_htf_swing=bool(row["l2_exclude_htf_swing"]) if "l2_exclude_htf_swing" in cols and row["l2_exclude_htf_swing"] is not None else None,
        )

    def get_selected_symbol(self) -> str | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT symbol FROM paper_selected_symbol WHERE id = 1"
            ).fetchone()
        return None if row is None else str(row["symbol"])

    def save_selected_symbol(self, symbol: str) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO paper_selected_symbol (id, symbol) VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET symbol = excluded.symbol
                """,
                (symbol,),
            )

    def save_auto_state(self, state: PaperAutoState, symbol: str | None = None) -> None:
        if not isinstance(state.enabled, bool):
            raise PaperTradingError("Auto trading enabled state must be a boolean.")
        if state.strategy_mode != "smc":
            raise PaperTradingError("Unsupported auto strategy mode.")
        if state.baseline_equity is not None and (
            not isinstance(state.baseline_equity, Decimal)
            or not state.baseline_equity.is_finite()
        ):
            raise PaperTradingError("Baseline equity must be a finite decimal value.")
        if state.enabled and (
            not state.baseline_date
            or not state.baseline_date.strip()
            or state.baseline_equity is None
        ):
            raise PaperTradingError(
                "Enabled auto trading requires a daily baseline date and equity."
            )
        l2_counter_val = getattr(state, "l2_allow_counter_setup", None)
        l2_pool_score_val = getattr(state, "l2_min_pool_score", None)
        l2_live_val = getattr(state, "l2_live_mode", None)
        l1_live_val = getattr(state, "l1_live_mode", None)

        def _opt_f(attr: str) -> float | None:
            v = getattr(state, attr, None)
            return None if v is None else float(v)

        def _opt_b(attr: str) -> int | None:
            v = getattr(state, attr, None)
            return None if v is None else int(bool(v))

        def _num_f(attr: str, default: float) -> float:
            v = getattr(state, attr, None)
            return float(default) if v is None else float(v)

        def _num_i(attr: str, default: int) -> int:
            v = getattr(state, attr, None)
            return int(default) if v is None else int(v)

        common_params = (
            int(state.enabled),
            state.setup_json,
            state.baseline_date,
            None if state.baseline_equity is None else str(state.baseline_equity),
            state.strategy_mode,
            getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h",
            getattr(state, "trigger_tf", "3min") or "3min",
            getattr(state, "setup_tf", "9min") or "9min",
            getattr(state, "macro_tf", "1h") or "1h",
            _num_f("displacement_mult", 0.5),
            int(getattr(state, "bypass_daily_loss", False) or False),
            _num_f("buffer_atr_mult", 0.8),
            _num_i("swing_left", 2),
            _num_f("max_penetration_atr", 1.0),
            _num_f("min_wick_body_ratio", 1.2),
            _num_f("eqh_tolerance_atr", 0.12),
            int(bool(getattr(state, "l2_enabled", True))),
            getattr(state, "l2_timeframe_preset", None) or getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h",
            getattr(state, "l2_trigger_tf", None) or getattr(state, "trigger_tf", "3min") or "3min",
            getattr(state, "l2_setup_tf", None) or getattr(state, "setup_tf", "9min") or "9min",
            getattr(state, "l2_macro_tf", None) or getattr(state, "macro_tf", "1h") or "1h",
            _num_f("l2_buffer_atr_mult", 0.8),
            _num_i("l2_swing_left", 2),
            _num_f("l2_min_penetration_atr", 0.025),
            _num_f("l2_primary_rr", 1.6),
            _num_f("l2_min_opposing_rr", 1.3),
            _num_f("l2_max_opposing_rr", 2.0),
            None if l2_pool_score_val is None else float(l2_pool_score_val),
            None if l2_counter_val is None else int(bool(l2_counter_val)),
            None if l2_live_val is None else int(bool(l2_live_val)),
            None if l1_live_val is None else int(bool(l1_live_val)),
            _opt_f("primary_rr"),
            _opt_f("max_chase_atr"),
            _opt_f("max_mss_body_atr"),
            _opt_f("l1_sl_min_dist"),
            _opt_f("l1_sl_max_dist"),
            _opt_f("l1_tp_floor"),
            _opt_f("l1_tp_ceiling"),
            _opt_f("l1_max_sl_atr"),
            _opt_f("l1_max_sl_chase_atr"),
            _opt_b("l1_ob_only"),
            _opt_b("l1_align_setup"),
            _opt_b("l1_london_ny_only"),
            _opt_f("l2_sl_min_dist"),
            _opt_f("l2_sl_max_dist"),
            _opt_f("l2_tp_floor"),
            _opt_f("l2_tp_ceiling"),
            _opt_f("l2_max_sl_atr"),
            _opt_f("l2_max_sl_chase_atr"),
            _opt_b("l2_exclude_htf_swing"),
        )
        col_list_sql = ", ".join(_AUTO_STATE_COMMON_COLS)
        ph_sql = ", ".join("?" for _ in _AUTO_STATE_COMMON_COLS)
        upd_sql = ",\n                    ".join(f"{c} = excluded.{c}" for c in _AUTO_STATE_COMMON_COLS)
        with self._connection() as connection:
            if symbol and symbol.strip():
                sym_clean = symbol.strip()
                connection.execute(
                    f"""
                    INSERT INTO paper_symbol_auto_state (
                        symbol, {col_list_sql}
                    ) VALUES (?, {ph_sql})
                    ON CONFLICT(symbol) DO UPDATE SET
                    {upd_sql}
                    """,
                    (sym_clean, *common_params),
                )
            else:
                connection.execute(
                    f"""
                    INSERT INTO paper_auto_state (
                        id, {col_list_sql}
                    ) VALUES (1, {ph_sql})
                    ON CONFLICT(id) DO UPDATE SET
                    {upd_sql}
                    """,
                    common_params,
                )

    def get_experimental_flow_configs(self) -> dict[str, dict[str, Any]]:
        with self._connection() as connection:
            exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'experimental_flow_configs'"
            ).fetchone()
            if exists is None:
                return {}
            rows = connection.execute(
                "SELECT flow_id, config_json FROM experimental_flow_configs ORDER BY flow_id"
            ).fetchall()
        out: dict[str, dict[str, Any]] = {}
        for row in rows:
            try:
                parsed = json.loads(str(row["config_json"]))
                if isinstance(parsed, dict):
                    out[str(row["flow_id"]).strip().upper()] = parsed
            except Exception:
                continue
        return out

    def get_experimental_flow_configs_version(self) -> tuple[int, int]:
        with self._connection() as connection:
            exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'experimental_flow_configs'"
            ).fetchone()
            if exists is None:
                return (0, 0)
            row = connection.execute(
                "SELECT COALESCE(MAX(updated_at_msc), 0) AS max_ts, COUNT(*) AS cnt FROM experimental_flow_configs"
            ).fetchone()
        if row is None:
            return (0, 0)
        return (int(row["max_ts"] or 0), int(row["cnt"] or 0))

    def save_experimental_flow_config(
        self,
        flow_id: str,
        config_dict: dict[str, Any],
        updated_at_msc: int | None = None,
    ) -> int:
        fid = flow_id.strip().upper()
        payload = json.dumps(config_dict, ensure_ascii=False)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS experimental_flow_configs (
                        flow_id TEXT PRIMARY KEY,
                        config_json TEXT NOT NULL,
                        updated_at_msc INTEGER NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS live_session_checkpoints (
                        boundary_msc INTEGER NOT NULL,
                        account_login INTEGER NOT NULL DEFAULT 0,
                        checkpoint_key TEXT NOT NULL,
                        account_currency TEXT NOT NULL DEFAULT 'USD',
                        balance TEXT NOT NULL,
                        equity TEXT NOT NULL,
                        recorded_at_msc INTEGER NOT NULL,
                        source TEXT NOT NULL DEFAULT 'realtime',
                        PRIMARY KEY (boundary_msc, account_login)
                    )
                    """
                )
                row = connection.execute(
                    "SELECT COALESCE(MAX(updated_at_msc), 0) AS max_ts FROM experimental_flow_configs"
                ).fetchone()
                cur_max = int(row["max_ts"] or 0) if row is not None else 0
                ts = (
                    int(updated_at_msc)
                    if updated_at_msc is not None
                    else max(int(time.time() * 1000), cur_max + 1)
                )
                connection.execute(
                    """
                    INSERT INTO experimental_flow_configs (flow_id, config_json, updated_at_msc)
                    VALUES (?, ?, ?)
                    ON CONFLICT(flow_id) DO UPDATE SET
                        config_json = excluded.config_json,
                        updated_at_msc = excluded.updated_at_msc
                    """,
                    (fid, payload, ts),
                )
                connection.commit()
                return ts
            except Exception:
                connection.rollback()
                raise

    def save_all_experimental_flow_configs(
        self,
        configs: dict[str, dict[str, Any]],
        updated_at_msc: int | None = None,
    ) -> int:
        if not configs:
            return 0
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS experimental_flow_configs (
                        flow_id TEXT PRIMARY KEY,
                        config_json TEXT NOT NULL,
                        updated_at_msc INTEGER NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS live_session_checkpoints (
                        boundary_msc INTEGER NOT NULL,
                        account_login INTEGER NOT NULL DEFAULT 0,
                        checkpoint_key TEXT NOT NULL,
                        account_currency TEXT NOT NULL DEFAULT 'USD',
                        balance TEXT NOT NULL,
                        equity TEXT NOT NULL,
                        recorded_at_msc INTEGER NOT NULL,
                        source TEXT NOT NULL DEFAULT 'realtime',
                        PRIMARY KEY (boundary_msc, account_login)
                    )
                    """
                )
                row = connection.execute(
                    "SELECT COALESCE(MAX(updated_at_msc), 0) AS max_ts FROM experimental_flow_configs"
                ).fetchone()
                cur_max = int(row["max_ts"] or 0) if row is not None else 0
                ts = (
                    int(updated_at_msc)
                    if updated_at_msc is not None
                    else max(int(time.time() * 1000), cur_max + 1)
                )
                rows_to_upsert = [
                    (str(fid).strip().upper(), json.dumps(cfg_dict, ensure_ascii=False), ts)
                    for fid, cfg_dict in configs.items()
                ]
                connection.executemany(
                    """
                    INSERT INTO experimental_flow_configs (flow_id, config_json, updated_at_msc)
                    VALUES (?, ?, ?)
                    ON CONFLICT(flow_id) DO UPDATE SET
                        config_json = excluded.config_json,
                        updated_at_msc = excluded.updated_at_msc
                    """,
                    rows_to_upsert,
                )
                connection.commit()
                return ts
            except Exception:
                connection.rollback()
                raise

    def reset_balance_and_baseline(
        self,
        new_balance: Decimal = Decimal("500"),
        baseline_date: str | None = None,
        currency: str | None = None,
    ) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                if currency is not None:
                    acc_cols = {
                        r["name"]
                        for r in connection.execute("PRAGMA table_info(paper_account)").fetchall()
                    }
                    if "currency" not in acc_cols:
                        connection.execute(
                            "ALTER TABLE paper_account ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD'"
                        )
                    ccy_norm = str(currency).strip().upper() or "USD"
                    connection.execute(
                        "UPDATE paper_account SET balance = ?, currency = ? WHERE id = 1",
                        (str(new_balance), ccy_norm),
                    )
                else:
                    connection.execute(
                        "UPDATE paper_account SET balance = ? WHERE id = 1",
                        (str(new_balance),),
                    )
                if baseline_date:
                    connection.execute(
                        "UPDATE paper_auto_state SET baseline_equity = ?, baseline_date = ? WHERE id = 1",
                        (str(new_balance), baseline_date),
                    )
                    connection.execute(
                        "UPDATE paper_symbol_auto_state SET baseline_equity = ?, baseline_date = ?",
                        (str(new_balance), baseline_date),
                    )
                else:
                    connection.execute(
                        "UPDATE paper_auto_state SET baseline_equity = ? WHERE id = 1",
                        (str(new_balance),),
                    )
                    connection.execute(
                        "UPDATE paper_symbol_auto_state SET baseline_equity = ?",
                        (str(new_balance),),
                    )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise

    def open_position(
        self,
        position: PaperPosition,
        cursor: str | None = None,
        origin: str = "manual",
    ) -> None:
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if not _is_supported_position_origin(origin):
            raise PaperTradingError(f"Unsupported position origin: {origin!r}.")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                _ensure_position_id_available(connection, position.position_id)
                open_rows = connection.execute(
                    """
                    SELECT owners.origin, positions.symbol
                    FROM open_positions AS positions
                    LEFT JOIN paper_position_owners AS owners USING (position_id)
                    """
                ).fetchall()
                if origin != "manual":
                    same_sym = [
                        r for r in open_rows
                        if str(r["symbol"]).strip().casefold() == position.symbol.strip().casefold()
                        and (r["origin"] or "legacy") == origin
                    ]
                    if same_sym:
                        raise PaperTradingError(
                            f"Auto SMC position ({origin}) already has an open position for {position.symbol}."
                        )
                _insert_open_position(connection, position)
                connection.execute(
                    "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, ?)",
                    (position.position_id, origin),
                )
                _save_cursor(connection, position.symbol, cursor)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def update_position_stop_loss(self, position_id: str, stop_loss: Decimal) -> None:
        _require_positive_decimal(stop_loss, "Stop Loss")
        with self._connection() as connection:
            connection.execute(
                "UPDATE open_positions SET stop_loss = ? WHERE position_id = ?",
                (str(stop_loss), position_id),
            )
            connection.commit()

    def update_position_protection(
        self, position_id: str, stop_loss: Decimal, take_profit: Decimal
    ) -> None:
        _require_non_negative_decimal(stop_loss, "Stop Loss")
        _require_positive_decimal(take_profit, "Take Profit")
        with self._connection() as connection:
            connection.execute(
                "UPDATE open_positions SET stop_loss = ?, take_profit = ? WHERE position_id = ?",
                (str(stop_loss), str(take_profit), position_id),
            )
            connection.commit()

    def realize_partial_close(
        self,
        position_id: str,
        remaining_volume: Decimal,
        realized_partial_pnl: Decimal,
        stop_loss: Decimal,
        take_profit: Decimal,
        partial_exit_price: Decimal | None = None,
        partial_closed_at_msc: int | None = None,
    ) -> None:
        _require_positive_decimal(remaining_volume, "Remaining volume")
        _require_finite_decimal(realized_partial_pnl, "Realized partial PnL")
        _require_non_negative_decimal(stop_loss, "Stop Loss")
        _require_positive_decimal(take_profit, "Take Profit")
        if partial_exit_price is not None:
            _require_positive_decimal(partial_exit_price, "Partial exit price")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                acc_row = connection.execute(
                    "SELECT balance FROM paper_account WHERE id = 1"
                ).fetchone()
                row = connection.execute(
                    "SELECT volume, margin_used, entry_price FROM open_positions WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
                if row is None or acc_row is None:
                    raise PaperTradingError("Open position was not found for partial close.")
                old_vol = Decimal(row["volume"])
                if remaining_volume >= old_vol:
                    raise PaperTradingError("Remaining volume must be strictly less than open volume for partial close.")
                old_margin = Decimal(row["margin_used"])
                new_margin = (
                    (old_margin * remaining_volume / old_vol)
                    if old_vol > Decimal("0")
                    else Decimal("0")
                )
                connection.execute(
                    """
                    UPDATE open_positions
                    SET volume = ?, margin_used = ?, stop_loss = ?, take_profit = ?
                    WHERE position_id = ?
                    """,
                    (
                        str(remaining_volume),
                        str(new_margin),
                        str(stop_loss),
                        str(take_profit),
                        position_id,
                    ),
                )
                new_balance = Decimal(acc_row["balance"]) + realized_partial_pnl
                connection.execute(
                    "UPDATE paper_account SET balance = ? WHERE id = 1",
                    (str(new_balance),),
                )
                closed_vol = old_vol - remaining_volume
                exit_px = (
                    Decimal(row["entry_price"]) if partial_exit_price is None else Decimal(partial_exit_price)
                )
                at_msc = int(partial_closed_at_msc) if partial_closed_at_msc else int(time.time() * 1000)
                connection.execute(_LIFECYCLE_DDL)
                connection.execute(_CLOSE_NOTES_DDL)
                prev = connection.execute(
                    "SELECT * FROM paper_position_lifecycle WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
                if prev is None:
                    connection.execute(
                        """
                        INSERT INTO paper_position_lifecycle (
                            position_id, initial_volume, partial_volume, partial_realized_pnl,
                            partial_exit_value, partial_closed_at_msc, partial_tp_done
                        ) VALUES (?, ?, ?, ?, ?, ?, 1)
                        """,
                        (
                            position_id,
                            str(old_vol),
                            str(closed_vol),
                            str(realized_partial_pnl),
                            str(closed_vol * exit_px),
                            at_msc,
                        ),
                    )
                else:
                    init_vol = prev["initial_volume"] if prev["initial_volume"] else str(old_vol)
                    connection.execute(
                        """
                        UPDATE paper_position_lifecycle
                        SET initial_volume = ?, partial_volume = ?, partial_realized_pnl = ?,
                            partial_exit_value = ?, partial_closed_at_msc = ?, partial_tp_done = 1
                        WHERE position_id = ?
                        """,
                        (
                            init_vol,
                            str(Decimal(prev["partial_volume"]) + closed_vol),
                            str(Decimal(prev["partial_realized_pnl"]) + realized_partial_pnl),
                            str(Decimal(prev["partial_exit_value"]) + closed_vol * exit_px),
                            at_msc,
                            position_id,
                        ),
                    )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def get_position_lifecycle(self, position_id: str) -> dict[str, Any] | None:
        try:
            with self._connection() as connection:
                row = connection.execute(
                    "SELECT * FROM paper_position_lifecycle WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
        except sqlite3.OperationalError:
            return None
        if row is None:
            return None
        risk_raw = row["initial_risk"]
        return {
            "partial_tp_done": bool(row["partial_tp_done"]),
            "tp_extensions": int(row["tp_extensions"] or 0),
            "defensive_locked": bool(row["defensive_locked"]),
            "initial_risk": Decimal(risk_raw) if risk_raw else None,
            "partial_realized_pnl": Decimal(row["partial_realized_pnl"]),
            "partial_closed_at_msc": row["partial_closed_at_msc"],
        }

    def save_position_lifecycle(
        self,
        position_id: str,
        *,
        tp_extensions: int | None = None,
        defensive_locked: bool | None = None,
        initial_risk: Decimal | None = None,
        partial_tp_done: bool | None = None,
    ) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(_LIFECYCLE_DDL)
                connection.execute(_CLOSE_NOTES_DDL)
                connection.execute(
                    "INSERT OR IGNORE INTO paper_position_lifecycle (position_id) VALUES (?)",
                    (position_id,),
                )
                if tp_extensions is not None:
                    connection.execute(
                        "UPDATE paper_position_lifecycle SET tp_extensions = ? WHERE position_id = ?",
                        (int(tp_extensions), position_id),
                    )
                if defensive_locked is not None:
                    connection.execute(
                        "UPDATE paper_position_lifecycle SET defensive_locked = ? WHERE position_id = ?",
                        (1 if defensive_locked else 0, position_id),
                    )
                if initial_risk is not None:
                    connection.execute(
                        "UPDATE paper_position_lifecycle SET initial_risk = ? WHERE position_id = ?",
                        (str(initial_risk), position_id),
                    )
                if partial_tp_done is not None:
                    connection.execute(
                        "UPDATE paper_position_lifecycle SET partial_tp_done = ? WHERE position_id = ?",
                        (1 if partial_tp_done else 0, position_id),
                    )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def partial_pnl_adjustment_after(self, timestamp_msc: int) -> Decimal:
        try:
            with self._connection() as connection:
                rows = connection.execute(
                    """
                    SELECT l.partial_realized_pnl AS pp, l.partial_closed_at_msc AS tp,
                           c.closed_at_msc AS tc, (o.position_id IS NOT NULL) AS is_open
                    FROM paper_position_lifecycle l
                    LEFT JOIN closed_trades c ON c.position_id = l.position_id
                    LEFT JOIN open_positions o ON o.position_id = l.position_id
                    WHERE l.partial_closed_at_msc IS NOT NULL
                    """
                ).fetchall()
        except sqlite3.OperationalError:
            return Decimal("0")
        adjustment = Decimal("0")
        for row in rows:
            pp = Decimal(row["pp"])
            tp = int(row["tp"])
            if row["tc"] is not None:
                if int(row["tc"]) > timestamp_msc and tp <= timestamp_msc:
                    adjustment -= pp
            elif row["is_open"] and tp > timestamp_msc:
                adjustment += pp
        return adjustment

    def upsert_live_position(
        self,
        position: PaperPosition,
        origin: str = "manual",
    ) -> bool:
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if not _is_supported_position_origin(origin):
            raise PaperTradingError(f"Unsupported live position origin: {origin!r}.")
        with self._connection() as connection:
            existing_ro = connection.execute(
                """
                SELECT p.volume, p.entry_price, p.stop_loss, p.take_profit,
                       o.origin AS owner_origin,
                       (SELECT 1 FROM closed_trades c WHERE c.position_id = p.position_id LIMIT 1) AS has_closed
                FROM open_positions p
                LEFT JOIN paper_position_owners o ON o.position_id = p.position_id
                WHERE p.position_id = ?
                """,
                (position.position_id,),
            ).fetchone()
            if (
                existing_ro is not None
                and existing_ro["has_closed"] is None
                and existing_ro["owner_origin"] is not None
                and str(existing_ro["volume"]) == str(position.volume)
                and str(existing_ro["entry_price"]) == str(position.entry_price)
                and str(existing_ro["stop_loss"]) == str(position.stop_loss)
                and str(existing_ro["take_profit"]) == str(position.take_profit)
            ):
                return False

            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                in_closed = connection.execute(
                    "SELECT realized_pnl FROM closed_trades WHERE position_id = ?",
                    (position.position_id,),
                ).fetchone()
                if in_closed is not None:
                    connection.execute(
                        "DELETE FROM closed_trades WHERE position_id = ?",
                        (position.position_id,),
                    )
                    partial_realized = Decimal("0")
                    try:
                        lc_row = connection.execute(
                            "SELECT partial_volume, partial_realized_pnl FROM paper_position_lifecycle WHERE position_id = ?",
                            (position.position_id,),
                        ).fetchone()
                        if lc_row is not None and Decimal(lc_row["partial_volume"]) > Decimal("0"):
                            partial_realized = Decimal(lc_row["partial_realized_pnl"])
                    except sqlite3.OperationalError:
                        partial_realized = Decimal("0")
                    acc = connection.execute(
                        "SELECT balance FROM paper_account WHERE id = 1"
                    ).fetchone()
                    if acc is not None:
                        close_delta = Decimal(in_closed["realized_pnl"]) - partial_realized
                        restored_bal = Decimal(acc["balance"]) - close_delta
                        connection.execute(
                            "UPDATE paper_account SET balance = ? WHERE id = 1",
                            (str(restored_bal),),
                        )

                existing = connection.execute(
                    "SELECT stop_loss, take_profit, volume, entry_price FROM open_positions WHERE position_id = ?",
                    (position.position_id,),
                ).fetchone()
                if existing is None:
                    _insert_open_position(connection, position)
                    connection.execute(
                        """
                        INSERT INTO paper_position_owners (position_id, origin)
                        VALUES (?, ?)
                        ON CONFLICT(position_id) DO UPDATE SET origin = excluded.origin
                        """,
                        (position.position_id, origin),
                    )
                    connection.commit()
                    return True

                connection.execute(
                    """
                    UPDATE open_positions
                    SET volume = ?, entry_price = ?, stop_loss = ?, take_profit = ?
                    WHERE position_id = ?
                    """,
                    (
                        str(position.volume),
                        str(position.entry_price),
                        str(position.stop_loss),
                        str(position.take_profit),
                        position.position_id,
                    ),
                )
                connection.execute(
                    """
                    INSERT OR IGNORE INTO paper_position_owners (position_id, origin)
                    VALUES (?, ?)
                    """,
                    (position.position_id, origin),
                )
                connection.commit()
                return False
            except Exception:
                connection.rollback()
                raise

    def close_position(
        self,
        position_id: str,
        trade: PaperTrade,
        *,
        aggregate_partial: bool = True,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
        pnl_currency: str | None = None,
    ) -> None:
        if trade.position.position_id != position_id:
            raise PaperTradingError("Closed trade does not match the requested position.")
        if not isinstance(trade.realized_pnl, Decimal) or not trade.realized_pnl.is_finite():
            raise PaperTradingError("Realized P&L must be a finite decimal value.")

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    f"SELECT {_POSITION_COLUMNS} FROM open_positions WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
                if row is None:
                    closed = connection.execute(
                        "SELECT 1 FROM closed_trades WHERE position_id = ?",
                        (position_id,),
                    ).fetchone()
                    message = (
                        "Position has already been closed."
                        if closed is not None
                        else "Open position was not found."
                    )
                    raise PaperTradingError(message)
                stored_position = _position_from_row(row)
                if (
                    stored_position.position_id != trade.position.position_id
                    or stored_position.symbol != trade.position.symbol
                    or stored_position.side != trade.position.side
                    or stored_position.opened_at_msc != trade.position.opened_at_msc
                    or stored_position.entry_price != trade.position.entry_price
                ):
                    raise PaperTradingError("Closed trade does not match the stored position.")

                acc_cols = {
                    r["name"]
                    for r in connection.execute("PRAGMA table_info(paper_account)").fetchall()
                }
                if "currency" in acc_cols:
                    account = connection.execute(
                        "SELECT balance, currency FROM paper_account WHERE id = 1"
                    ).fetchone()
                else:
                    account = connection.execute(
                        "SELECT balance FROM paper_account WHERE id = 1"
                    ).fetchone()
                if account is None:
                    raise PaperTradingError("Paper trading account has not been initialized.")
                eff_pnl_ccy = str(
                    pnl_currency
                    or (account["currency"] if "currency" in account.keys() else None)
                    or "USD"
                ).strip().upper() or "USD"
                recorded_position = trade.position
                recorded_exit = trade.exit_price
                recorded_pnl = trade.realized_pnl
                try:
                    lifecycle = connection.execute(
                        "SELECT * FROM paper_position_lifecycle WHERE position_id = ?",
                        (position_id,),
                    ).fetchone()
                except sqlite3.OperationalError:
                    lifecycle = None
                balance_delta = trade.realized_pnl
                if lifecycle is not None and Decimal(lifecycle["partial_volume"]) > Decimal("0"):
                    if aggregate_partial:
                        partial_vol = Decimal(lifecycle["partial_volume"])
                        runner_vol = trade.position.volume
                        total_vol = runner_vol + partial_vol
                        recorded_position = replace(trade.position, volume=total_vol)
                        recorded_exit = (
                            trade.exit_price * runner_vol + Decimal(lifecycle["partial_exit_value"])
                        ) / total_vol
                        recorded_pnl = trade.realized_pnl + Decimal(lifecycle["partial_realized_pnl"])
                    else:
                        balance_delta = trade.realized_pnl - Decimal(lifecycle["partial_realized_pnl"])
                new_balance = Decimal(account["balance"]) + balance_delta
                connection.execute(
                    "UPDATE paper_account SET balance = ? WHERE id = 1",
                    (str(new_balance),),
                )
                connection.execute(
                    "DELETE FROM open_positions WHERE position_id = ?",
                    (position_id,),
                )
                closed_cols = {
                    r["name"]
                    for r in connection.execute("PRAGMA table_info(closed_trades)").fetchall()
                }
                if "pnl_currency" in closed_cols:
                    connection.execute(
                        f"""
                        INSERT INTO closed_trades (
                            {_POSITION_COLUMNS}, exit_price, closed_at_msc, reason, realized_pnl, pnl_currency
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        _position_values(recorded_position)
                        + (
                            str(recorded_exit),
                            trade.closed_at_msc,
                            trade.reason,
                            str(recorded_pnl),
                            eff_pnl_ccy,
                        ),
                    )
                else:
                    connection.execute(
                        f"""
                        INSERT INTO closed_trades (
                            {_POSITION_COLUMNS}, exit_price, closed_at_msc, reason, realized_pnl
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        _position_values(recorded_position)
                        + (
                            str(recorded_exit),
                            trade.closed_at_msc,
                            trade.reason,
                            str(recorded_pnl),
                        ),
                    )
                meta_dict = close_meta if isinstance(close_meta, dict) else {}
                eff_note = str(close_note if close_note is not None else meta_dict.get("close_note") or "").strip()
                if eff_note or meta_dict:
                    connection.execute(_CLOSE_NOTES_DDL)
                    src_val = str(meta_dict.get("close_source") or "manual").strip() or "manual"
                    code_val = str(meta_dict.get("close_reason_code") or "").strip() or None
                    rev_id_val = str(meta_dict.get("review_id") or "").strip() or None
                    model_val = str(meta_dict.get("model") or "").strip() or None
                    raw_sc = meta_dict.get("ai_score")
                    sc_val: float | None = None
                    if raw_sc is not None:
                        try:
                            sc_val = float(raw_sc)
                        except (TypeError, ValueError):
                            sc_val = None
                    connection.execute(
                        """
                        INSERT INTO paper_trade_close_notes (
                            position_id, close_source, close_reason_code, close_note,
                            ai_score, review_id, model, closed_at_msc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(position_id) DO UPDATE SET
                            close_source = excluded.close_source,
                            close_reason_code = excluded.close_reason_code,
                            close_note = excluded.close_note,
                            ai_score = excluded.ai_score,
                            review_id = excluded.review_id,
                            model = excluded.model,
                            closed_at_msc = excluded.closed_at_msc
                        """,
                        (
                            str(position_id),
                            src_val,
                            code_val,
                            eff_note or (code_val or src_val),
                            sc_val,
                            rev_id_val,
                            model_val,
                            int(trade.closed_at_msc),
                        ),
                    )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def save_close_note(
        self,
        position_id: str,
        *,
        close_note: str,
        close_source: str = "manual",
        close_reason_code: str | None = None,
        ai_score: float | None = None,
        review_id: str | None = None,
        model: str | None = None,
        closed_at_msc: int | None = None,
    ) -> None:
        pid = str(position_id or "").strip()
        note_clean = str(close_note or "").strip()
        if not pid or not note_clean:
            return
        eff_msc = int(closed_at_msc) if closed_at_msc is not None else int(time.time() * 1000)
        sc_val: float | None = None
        if ai_score is not None:
            try:
                sc_val = float(ai_score)
            except (TypeError, ValueError):
                sc_val = None
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(_CLOSE_NOTES_DDL)
                connection.execute(
                    """
                    INSERT INTO paper_trade_close_notes (
                        position_id, close_source, close_reason_code, close_note,
                        ai_score, review_id, model, closed_at_msc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(position_id) DO UPDATE SET
                        close_source = excluded.close_source,
                        close_reason_code = excluded.close_reason_code,
                        close_note = excluded.close_note,
                        ai_score = excluded.ai_score,
                        review_id = excluded.review_id,
                        model = excluded.model,
                        closed_at_msc = excluded.closed_at_msc
                    """,
                    (
                        pid,
                        str(close_source or "manual").strip() or "manual",
                        str(close_reason_code).strip() if close_reason_code else None,
                        note_clean,
                        sc_val,
                        str(review_id).strip() if review_id else None,
                        str(model).strip() if model else None,
                        eff_msc,
                    ),
                )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def get_close_note(self, position_id: str) -> dict[str, Any] | None:
        pid = str(position_id or "").strip()
        if not pid:
            return None
        return self.get_close_notes_bulk([pid]).get(pid)

    def get_close_notes_bulk(
        self, position_ids: Sequence[str]
    ) -> dict[str, dict[str, Any]]:
        unique_ids = [str(pid).strip() for pid in dict.fromkeys(position_ids) if str(pid or "").strip()]
        if not unique_ids:
            return {}
        out: dict[str, dict[str, Any]] = {}
        chunk_size = 400
        try:
            with self._connection() as connection:
                has_tbl = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_trade_close_notes'"
                ).fetchone()
                if has_tbl is None:
                    return {}
                for start in range(0, len(unique_ids), chunk_size):
                    batch = unique_ids[start : start + chunk_size]
                    ph = ",".join("?" for _ in batch)
                    rows = connection.execute(
                        f"""
                        SELECT position_id, close_source, close_reason_code, close_note,
                               ai_score, review_id, model, closed_at_msc
                        FROM paper_trade_close_notes
                        WHERE position_id IN ({ph})
                        """,
                        tuple(batch),
                    ).fetchall()
                    for r in rows:
                        out[str(r["position_id"])] = {
                            "close_source": str(r["close_source"] or "manual"),
                            "close_reason_code": str(r["close_reason_code"]) if r["close_reason_code"] else None,
                            "close_note": str(r["close_note"] or ""),
                            "ai_score": float(r["ai_score"]) if r["ai_score"] is not None else None,
                            "review_id": str(r["review_id"]) if r["review_id"] else None,
                            "model": str(r["model"]) if r["model"] else None,
                            "closed_at_msc": int(r["closed_at_msc"] or 0),
                        }
        except sqlite3.OperationalError:
            return {}
        return out

    def get_tick_cursor(self, symbol: str) -> str | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT cursor FROM tick_cursors WHERE symbol = ?",
                (symbol,),
            ).fetchone()
        return None if row is None else str(row["cursor"])

    def set_tick_cursor(self, symbol: str, cursor: str) -> None:
        if not symbol or not cursor:
            raise ValueError("Tick cursor requires a symbol and canonical tick identity.")
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO tick_cursors (symbol, cursor) VALUES (?, ?)
                ON CONFLICT(symbol) DO UPDATE SET cursor = excluded.cursor
                """,
                (symbol, cursor),
            )

    def get_live_session_checkpoint(
        self, boundary_msc: int, account_login: int = 0
    ) -> dict[str, Any] | None:
        if isinstance(boundary_msc, bool) or not isinstance(boundary_msc, int) or boundary_msc < 0:
            return None
        login_val = int(account_login or 0)
        with self._connection() as connection:
            table_ok = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'live_session_checkpoints'"
            ).fetchone()
            if table_ok is None:
                return None
            row = connection.execute(
                """
                SELECT boundary_msc, account_login, checkpoint_key, account_currency,
                       balance, equity, recorded_at_msc, source
                FROM live_session_checkpoints
                WHERE boundary_msc = ? AND account_login = ?
                """,
                (boundary_msc, login_val),
            ).fetchone()
        if row is None:
            return None
        try:
            bal_dec = Decimal(str(row["balance"]))
            eq_dec = Decimal(str(row["equity"]))
        except Exception:
            return None
        if not bal_dec.is_finite() or not eq_dec.is_finite() or eq_dec <= Decimal("0"):
            return None
        return {
            "boundary_msc": int(row["boundary_msc"]),
            "account_login": int(row["account_login"]),
            "checkpoint_key": str(row["checkpoint_key"]),
            "account_currency": str(row["account_currency"]),
            "balance": bal_dec,
            "equity": eq_dec,
            "recorded_at_msc": int(row["recorded_at_msc"]),
            "source": str(row["source"]),
        }

    def save_live_session_checkpoint(
        self,
        *,
        boundary_msc: int,
        checkpoint_key: str,
        balance: Decimal,
        equity: Decimal,
        recorded_at_msc: int,
        account_login: int = 0,
        account_currency: str = "USD",
        source: str = "realtime",
        overwrite: bool = False,
    ) -> None:
        if isinstance(boundary_msc, bool) or not isinstance(boundary_msc, int) or boundary_msc < 0:
            raise PaperTradingError("Live session checkpoint boundary_msc must be a non-negative integer.")
        if not checkpoint_key or not str(checkpoint_key).strip():
            raise PaperTradingError("Live session checkpoint requires a non-empty checkpoint_key.")
        _require_positive_decimal(equity, "Live session checkpoint equity")
        if not isinstance(balance, Decimal) or not balance.is_finite():
            raise PaperTradingError("Live session checkpoint balance must be a finite decimal value.")
        login_val = int(account_login or 0)
        ccy_val = str(account_currency or "USD").strip().upper() or "USD"
        src_val = str(source or "realtime").strip() or "realtime"
        with self._connection() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS live_session_checkpoints (
                    boundary_msc INTEGER NOT NULL,
                    account_login INTEGER NOT NULL DEFAULT 0,
                    checkpoint_key TEXT NOT NULL,
                    account_currency TEXT NOT NULL DEFAULT 'USD',
                    balance TEXT NOT NULL,
                    equity TEXT NOT NULL,
                    recorded_at_msc INTEGER NOT NULL,
                    source TEXT NOT NULL DEFAULT 'realtime',
                    PRIMARY KEY (boundary_msc, account_login)
                )
                """
            )
            if overwrite:
                connection.execute(
                    """
                    INSERT INTO live_session_checkpoints (
                        boundary_msc, account_login, checkpoint_key, account_currency,
                        balance, equity, recorded_at_msc, source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(boundary_msc, account_login) DO UPDATE SET
                        checkpoint_key = excluded.checkpoint_key,
                        account_currency = excluded.account_currency,
                        balance = excluded.balance,
                        equity = excluded.equity,
                        recorded_at_msc = excluded.recorded_at_msc,
                        source = excluded.source
                    """,
                    (
                        boundary_msc,
                        login_val,
                        str(checkpoint_key).strip(),
                        ccy_val,
                        str(balance),
                        str(equity),
                        int(recorded_at_msc),
                        src_val,
                    ),
                )
            else:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO live_session_checkpoints (
                        boundary_msc, account_login, checkpoint_key, account_currency,
                        balance, equity, recorded_at_msc, source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        boundary_msc,
                        login_val,
                        str(checkpoint_key).strip(),
                        ccy_val,
                        str(balance),
                        str(equity),
                        int(recorded_at_msc),
                        src_val,
                    ),
                )


def _require_initialized_account(connection: sqlite3.Connection) -> None:
    if connection.execute("SELECT 1 FROM paper_account WHERE id = 1").fetchone() is None:
        raise PaperTradingError("Paper trading account has not been initialized.")


def _ensure_position_id_available(connection: sqlite3.Connection, position_id: str) -> None:
    existing = connection.execute(
        """
        SELECT 1 FROM open_positions WHERE position_id = ?
        UNION ALL
        SELECT 1 FROM closed_trades WHERE position_id = ?
        LIMIT 1
        """,
        (position_id, position_id),
    ).fetchone()
    if existing is not None:
        raise PaperTradingError("Position ID has already been used.")


def _insert_open_position(connection: sqlite3.Connection, position: PaperPosition) -> None:
    connection.execute(
        f"INSERT INTO open_positions ({_POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        _position_values(position),
    )


def _save_cursor(
    connection: sqlite3.Connection, symbol: str, cursor: str | None
) -> None:
    if cursor is None:
        return
    connection.execute(
        """
        INSERT INTO tick_cursors (symbol, cursor) VALUES (?, ?)
        ON CONFLICT(symbol) DO UPDATE SET cursor = excluded.cursor
        """,
        (symbol, cursor),
    )


def _position_values(position: PaperPosition) -> tuple[str | int, ...]:
    return (
        position.position_id,
        position.symbol,
        position.side,
        str(position.volume),
        str(position.entry_price),
        str(position.stop_loss),
        str(position.take_profit),
        position.opened_at_msc,
        str(position.margin_used),
    )


def _position_from_row(row: sqlite3.Row) -> PaperPosition:
    return PaperPosition(
        position_id=str(row["position_id"]),
        symbol=str(row["symbol"]),
        side=row["side"],
        volume=Decimal(row["volume"]),
        entry_price=Decimal(row["entry_price"]),
        stop_loss=Decimal(row["stop_loss"]),
        take_profit=Decimal(row["take_profit"]),
        opened_at_msc=int(row["opened_at_msc"]),
        margin_used=Decimal(row["margin_used"]),
    )


def _trade_from_row(row: sqlite3.Row) -> PaperTrade:
    raw_ccy = row["pnl_currency"] if "pnl_currency" in row.keys() else None
    clean_ccy = str(raw_ccy).strip().upper() if raw_ccy else None
    return PaperTrade(
        position=_position_from_row(row),
        exit_price=Decimal(row["exit_price"]),
        closed_at_msc=int(row["closed_at_msc"]),
        reason=row["reason"],
        realized_pnl=Decimal(row["realized_pnl"]),
        pnl_currency=clean_ccy,
    )


def _require_positive_decimal(value: Decimal, label: str) -> None:
    if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
        raise PaperTradingError(f"{label} must be a positive finite decimal value.")


def _require_non_negative_decimal(value: Decimal, label: str) -> None:
    if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
        raise PaperTradingError(f"{label} must be a non-negative finite decimal value.")


def _require_finite_decimal(value: Decimal, label: str) -> None:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PaperTradingError(f"{label} must be a finite decimal value.")

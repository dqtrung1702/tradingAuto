from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
import sqlite3
from typing import Iterator, Literal, Sequence

from .paper_trading import (
    ExitReason,
    PaperAccount,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Side,
)


_POSITION_COLUMNS = (
    "position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
    "opened_at_msc, margin_used"
)


@dataclass(frozen=True)
class PaperScalpCycle:
    cycle_id: str
    symbol: str
    side: Side
    stop_loss: Decimal
    frozen_atr: Decimal
    initial_equity: Decimal
    risk_budget: Decimal
    take_profit: Decimal
    fill_count: int
    opened_at_msc: int
    status: Literal["active", "closed"]
    closed_at_msc: int | None = None
    close_reason: ExitReason | None = None
    realized_pnl: Decimal | None = None


@dataclass(frozen=True)
class PaperAutoState:
    enabled: bool
    setup_json: str | None
    baseline_date: str | None
    baseline_equity: Decimal | None
    strategy_mode: Literal["smc", "scalp_9m_3m"] = "smc"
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


class PaperStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        if self.db_path != Path(":memory:"):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=15, isolation_level=None)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            if self.db_path != Path(":memory:"):
                connection.execute("PRAGMA synchronous = NORMAL")
            yield connection
        finally:
            connection.close()

    def initialize(
        self,
        initial_balance: Decimal = Decimal("500"),
        leverage: int = 200,
    ) -> None:
        _require_positive_decimal(initial_balance, "Initial balance")
        if isinstance(leverage, bool) or not isinstance(leverage, int) or leverage <= 0:
            raise PaperTradingError("Virtual leverage must be a positive integer.")

        with self._connection() as connection:
            if self.db_path != Path(":memory:"):
                connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_account (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        balance TEXT NOT NULL,
                        leverage TEXT NOT NULL
                    )
                    """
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
                        realized_pnl TEXT NOT NULL
                    )
                    """
                )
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
                connection.execute(
                    """
                    INSERT OR IGNORE INTO paper_auto_state (
                        id, enabled, setup_json, baseline_date, baseline_equity,
                        strategy_mode, timeframe_preset, trigger_tf, setup_tf, macro_tf, displacement_mult, bypass_daily_loss,
                        buffer_atr_mult, swing_left, max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr
                    ) VALUES (1, 0, NULL, NULL, NULL, 'smc', '3m_9m_1h', '3min', '9min', '1h', 0.5, 0, 0.8, 2, 1.0, 1.2, 0.12)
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
                        eqh_tolerance_atr REAL NOT NULL DEFAULT 0.12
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
                    CREATE TABLE IF NOT EXISTS paper_auto_cycles (
                        cycle_id TEXT PRIMARY KEY,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
                        stop_loss TEXT NOT NULL,
                        frozen_atr TEXT NOT NULL,
                        initial_equity TEXT NOT NULL,
                        risk_budget TEXT NOT NULL,
                        take_profit TEXT NOT NULL,
                        fill_count INTEGER NOT NULL CHECK (fill_count > 0),
                        opened_at_msc INTEGER NOT NULL CHECK (opened_at_msc >= 0),
                        status TEXT NOT NULL CHECK (status IN ('active', 'closed')),
                        closed_at_msc INTEGER,
                        close_reason TEXT CHECK (
                            close_reason IS NULL OR close_reason IN ('manual', 'stop_loss', 'take_profit')
                        ),
                        realized_pnl TEXT,
                        CHECK (
                            (status = 'active' AND closed_at_msc IS NULL
                                AND close_reason IS NULL AND realized_pnl IS NULL)
                            OR
                            (status = 'closed' AND closed_at_msc IS NOT NULL
                                AND close_reason IS NOT NULL AND realized_pnl IS NOT NULL)
                        )
                    )
                    """
                )
                connection.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS idx_paper_one_active_scalp_cycle "
                    "ON paper_auto_cycles (status) WHERE status = 'active'"
                )
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS paper_position_owners (
                        position_id TEXT PRIMARY KEY,
                        origin TEXT NOT NULL CHECK (origin IN ('manual', 'auto_smc', 'auto_scalp')),
                        cycle_id TEXT REFERENCES paper_auto_cycles(cycle_id),
                        fill_index INTEGER,
                        CHECK (
                            (origin = 'auto_scalp' AND cycle_id IS NOT NULL AND fill_index IS NOT NULL)
                            OR
                            (origin IN ('manual', 'auto_smc') AND cycle_id IS NULL AND fill_index IS NULL)
                        ),
                        UNIQUE (cycle_id, fill_index)
                    )
                    """
                )
                account = connection.execute(
                    "SELECT id FROM paper_account WHERE id = 1"
                ).fetchone()
                if account is None:
                    connection.execute(
                        "INSERT INTO paper_account (id, balance, leverage) VALUES (1, ?, ?)",
                        (str(initial_balance), str(leverage)),
                    )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def get_account(self) -> PaperAccount:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT balance, leverage FROM paper_account WHERE id = 1"
            ).fetchone()
        if row is None:
            raise PaperTradingError("Paper trading account has not been initialized.")
        return PaperAccount(balance=Decimal(row["balance"]), leverage=Decimal(row["leverage"]))

    def get_open_positions(self) -> list[PaperPosition]:
        with self._connection() as connection:
            rows = connection.execute(
                f"SELECT {_POSITION_COLUMNS} FROM open_positions ORDER BY opened_at_msc, position_id"
            ).fetchall()
        return [_position_from_row(row) for row in rows]

    def get_active_scalp_cycle(self) -> PaperScalpCycle | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM paper_auto_cycles WHERE status = 'active'"
            ).fetchone()
        return None if row is None else _scalp_cycle_from_row(row)

    def get_latest_scalp_cycle(self) -> PaperScalpCycle | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM paper_auto_cycles ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        return None if row is None else _scalp_cycle_from_row(row)

    def get_auto_fills_opened_since(
        self,
        opened_at_msc: int,
        *,
        origin: Literal["auto_smc", "auto_scalp"],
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

    def get_scalp_cycles_opened_since(self, opened_at_msc: int) -> int:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT COUNT(*) AS count FROM paper_auto_cycles WHERE opened_at_msc >= ?",
                (opened_at_msc,),
            ).fetchone()
        return int(row["count"])

    def get_scalp_cycle_positions(self, cycle_id: str) -> list[PaperPosition]:
        with self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT {_POSITION_COLUMNS}
                FROM paper_position_owners AS owners
                JOIN open_positions AS positions USING (position_id)
                WHERE owners.cycle_id = ? AND owners.origin = 'auto_scalp'
                ORDER BY owners.fill_index
                """,
                (cycle_id,),
            ).fetchall()
        return [_position_from_row(row) for row in rows]

    def get_position_origin(
        self, position_id: str
    ) -> Literal["manual", "auto_smc", "auto_scalp", "legacy"]:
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

    def get_history(self, limit: int = 100) -> list[PaperTrade]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("History limit must be a positive integer.")
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT position_id, symbol, side, volume, entry_price, stop_loss,
                       take_profit, opened_at_msc, margin_used, exit_price,
                       closed_at_msc, reason, realized_pnl
                FROM closed_trades
                ORDER BY closed_at_msc DESC, rowid DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [_trade_from_row(row) for row in rows]

    def get_history_closed_since(self, closed_at_msc: int) -> list[PaperTrade]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT position_id, symbol, side, volume, entry_price, stop_loss,
                       take_profit, opened_at_msc, margin_used, exit_price,
                       closed_at_msc, reason, realized_pnl
                FROM closed_trades
                WHERE closed_at_msc >= ?
                ORDER BY closed_at_msc, rowid
                """,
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

    def get_auto_state(self, symbol: str | None = None) -> PaperAutoState:
        with self._connection() as connection:
            row = None
            if symbol:
                sym_clean = symbol.strip()
                row = connection.execute(
                    "SELECT * FROM paper_symbol_auto_state WHERE symbol = ?",
                    (sym_clean,),
                ).fetchone()
            if row is None:
                row = connection.execute(
                    "SELECT * FROM paper_auto_state WHERE id = 1"
                ).fetchone()
        if row is None:
            return PaperAutoState(False, None, None, None)
        equity = row["baseline_equity"]
        cols = row.keys()
        return PaperAutoState(
            enabled=bool(row["enabled"]),
            setup_json=row["setup_json"],
            baseline_date=row["baseline_date"],
            baseline_equity=None if equity is None else Decimal(equity),
            strategy_mode=row["strategy_mode"] if "strategy_mode" in cols else "smc",
            timeframe_preset=row["timeframe_preset"] if "timeframe_preset" in cols and row["timeframe_preset"] else "3m_9m_1h",
            trigger_tf=row["trigger_tf"] if "trigger_tf" in cols and row["trigger_tf"] else "3min",
            setup_tf=row["setup_tf"] if "setup_tf" in cols and row["setup_tf"] else "9min",
            macro_tf=row["macro_tf"] if "macro_tf" in cols and row["macro_tf"] else "1h",
            displacement_mult=float(row["displacement_mult"]) if "displacement_mult" in cols and row["displacement_mult"] is not None else 0.5,
            bypass_daily_loss=bool(row["bypass_daily_loss"]) if "bypass_daily_loss" in cols and row["bypass_daily_loss"] is not None else False,
            buffer_atr_mult=float(row["buffer_atr_mult"]) if "buffer_atr_mult" in cols and row["buffer_atr_mult"] is not None else 0.8,
            swing_left=int(row["swing_left"]) if "swing_left" in cols and row["swing_left"] is not None else 2,
            max_penetration_atr=float(row["max_penetration_atr"]) if "max_penetration_atr" in cols and row["max_penetration_atr"] is not None else 1.0,
            min_wick_body_ratio=float(row["min_wick_body_ratio"]) if "min_wick_body_ratio" in cols and row["min_wick_body_ratio"] is not None else 1.2,
            eqh_tolerance_atr=float(row["eqh_tolerance_atr"]) if "eqh_tolerance_atr" in cols and row["eqh_tolerance_atr"] is not None else 0.12,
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
        if state.strategy_mode not in ("smc", "scalp_9m_3m"):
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
        with self._connection() as connection:
            if symbol:
                sym_clean = symbol.strip()
                connection.execute(
                    """
                    INSERT INTO paper_symbol_auto_state (
                        symbol, enabled, setup_json, baseline_date, baseline_equity,
                        strategy_mode, timeframe_preset, trigger_tf, setup_tf, macro_tf,
                        displacement_mult, bypass_daily_loss, buffer_atr_mult, swing_left,
                        max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol) DO UPDATE SET
                        enabled = excluded.enabled,
                        setup_json = excluded.setup_json,
                        baseline_date = excluded.baseline_date,
                        baseline_equity = excluded.baseline_equity,
                        strategy_mode = excluded.strategy_mode,
                        timeframe_preset = excluded.timeframe_preset,
                        trigger_tf = excluded.trigger_tf,
                        setup_tf = excluded.setup_tf,
                        macro_tf = excluded.macro_tf,
                        displacement_mult = excluded.displacement_mult,
                        bypass_daily_loss = excluded.bypass_daily_loss,
                        buffer_atr_mult = excluded.buffer_atr_mult,
                        swing_left = excluded.swing_left,
                        max_penetration_atr = excluded.max_penetration_atr,
                        min_wick_body_ratio = excluded.min_wick_body_ratio,
                        eqh_tolerance_atr = excluded.eqh_tolerance_atr
                    """,
                    (
                        sym_clean,
                        int(state.enabled),
                        state.setup_json,
                        state.baseline_date,
                        None if state.baseline_equity is None else str(state.baseline_equity),
                        state.strategy_mode,
                        getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h",
                        getattr(state, "trigger_tf", "3min") or "3min",
                        getattr(state, "setup_tf", "9min") or "9min",
                        getattr(state, "macro_tf", "1h") or "1h",
                        float(getattr(state, "displacement_mult", 0.5) or 0.5),
                        int(getattr(state, "bypass_daily_loss", False) or False),
                        float(getattr(state, "buffer_atr_mult", 0.8) or 0.8),
                        int(getattr(state, "swing_left", 2) or 2),
                        float(getattr(state, "max_penetration_atr", 1.0) or 1.0),
                        float(getattr(state, "min_wick_body_ratio", 1.2) or 1.2),
                        float(getattr(state, "eqh_tolerance_atr", 0.12) or 0.12),
                    ),
                )
            connection.execute(
                """
                INSERT INTO paper_auto_state (
                    id, enabled, setup_json, baseline_date, baseline_equity,
                    strategy_mode, timeframe_preset, trigger_tf, setup_tf, macro_tf,
                    displacement_mult, bypass_daily_loss, buffer_atr_mult, swing_left,
                    max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr
                ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    enabled = excluded.enabled,
                    setup_json = excluded.setup_json,
                    baseline_date = excluded.baseline_date,
                    baseline_equity = excluded.baseline_equity,
                    strategy_mode = excluded.strategy_mode,
                    timeframe_preset = excluded.timeframe_preset,
                    trigger_tf = excluded.trigger_tf,
                    setup_tf = excluded.setup_tf,
                    macro_tf = excluded.macro_tf,
                    displacement_mult = excluded.displacement_mult,
                    bypass_daily_loss = excluded.bypass_daily_loss,
                    buffer_atr_mult = excluded.buffer_atr_mult,
                    swing_left = excluded.swing_left,
                    max_penetration_atr = excluded.max_penetration_atr,
                    min_wick_body_ratio = excluded.min_wick_body_ratio,
                    eqh_tolerance_atr = excluded.eqh_tolerance_atr
                """,
                (
                    int(state.enabled),
                    state.setup_json,
                    state.baseline_date,
                    None if state.baseline_equity is None else str(state.baseline_equity),
                    state.strategy_mode,
                    getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h",
                    getattr(state, "trigger_tf", "3min") or "3min",
                    getattr(state, "setup_tf", "9min") or "9min",
                    getattr(state, "macro_tf", "1h") or "1h",
                    float(getattr(state, "displacement_mult", 0.5) or 0.5),
                    int(getattr(state, "bypass_daily_loss", False) or False),
                    float(getattr(state, "buffer_atr_mult", 0.8) or 0.8),
                    int(getattr(state, "swing_left", 2) or 2),
                    float(getattr(state, "max_penetration_atr", 1.0) or 1.0),
                    float(getattr(state, "min_wick_body_ratio", 1.2) or 1.2),
                    float(getattr(state, "eqh_tolerance_atr", 0.12) or 0.12),
                ),
            )

    def reset_balance_and_baseline(
        self,
        new_balance: Decimal = Decimal("500"),
        baseline_date: str | None = None,
    ) -> None:
        """Đặt lại số dư tài khoản về new_balance (500 USD) và cập nhật baseline_equity về new_balance."""
        with self._connection() as connection:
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

    def open_position(
        self,
        position: PaperPosition,
        cursor: str | None = None,
        origin: Literal["manual", "auto_smc", "auto_scalp"] = "manual",
    ) -> None:
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if origin not in ("manual", "auto_smc", "auto_scalp"):
            raise PaperTradingError(f"Unsupported position origin: {origin!r}.")
        if origin == "auto_scalp":
            raise PaperTradingError("Scalp positions must be opened through a scalp cycle.")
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
                if origin == "auto_smc":
                    same_sym = [
                        r for r in open_rows
                        if str(r["symbol"]).strip().casefold() == position.symbol.strip().casefold()
                    ]
                    if same_sym:
                        raise PaperTradingError(
                            f"Auto SMC position cannot coexist with an open position for {position.symbol}."
                        )
                    if _has_active_scalp_cycle(connection):
                        active_sym_row = connection.execute(
                            "SELECT symbol FROM paper_auto_cycles WHERE status = 'active'"
                        ).fetchone()
                        if active_sym_row and str(active_sym_row["symbol"]).strip().casefold() == position.symbol.strip().casefold():
                            raise PaperTradingError(
                                f"Auto SMC positions cannot coexist with active scalp cycle on {position.symbol}."
                            )
                else:
                    if any(
                        row["origin"] not in ("manual", "auto_scalp")
                        for row in open_rows
                    ):
                        raise PaperTradingError(
                            "Manual positions cannot coexist with auto-managed or legacy positions."
                        )
                    if any(row["origin"] == "manual" for row in open_rows):
                        raise PaperTradingError("Only one independent manual position is allowed.")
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

    def open_scalp_cycle(
        self, cycle: PaperScalpCycle, position: PaperPosition, cursor: str
    ) -> None:
        _validate_new_scalp_cycle(cycle)
        _validate_cycle_position(cycle, position, initial=True)
        _validate_cursor(position.symbol, cursor)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                if connection.execute(
                    "SELECT 1 FROM paper_auto_cycles WHERE cycle_id = ?",
                    (cycle.cycle_id,),
                ).fetchone() is not None:
                    raise PaperTradingError("Scalp cycle ID has already been used.")
                if _has_active_scalp_cycle(connection):
                    raise PaperTradingError("An auto-managed cycle is already active.")
                _ensure_scalp_can_coexist(connection)
                _ensure_position_id_available(connection, position.position_id)
                _insert_scalp_cycle(connection, cycle)
                _insert_open_position(connection, position)
                connection.execute(
                    """
                    INSERT INTO paper_position_owners (
                        position_id, origin, cycle_id, fill_index
                    ) VALUES (?, 'auto_scalp', ?, 1)
                    """,
                    (position.position_id, cycle.cycle_id),
                )
                _save_cursor(connection, position.symbol, cursor)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def add_scalp_cycle_position(
        self,
        cycle_id: str,
        position: PaperPosition,
        cursor: str,
        take_profit: Decimal | None = None,
    ) -> None:
        _validate_cursor(position.symbol, cursor)
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if take_profit is not None:
            _require_positive_decimal(take_profit, "Take Profit")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                cycle_row = connection.execute(
                    "SELECT * FROM paper_auto_cycles WHERE cycle_id = ? AND status = 'active'",
                    (cycle_id,),
                ).fetchone()
                if cycle_row is None:
                    raise PaperTradingError("Active scalp cycle was not found.")
                cycle = _scalp_cycle_from_row(cycle_row)
                updated_cycle = (
                    replace(cycle, take_profit=take_profit)
                    if take_profit is not None
                    else cycle
                )
                _validate_cycle_position(updated_cycle, position, initial=False)
                other_cycle_active = _has_active_scalp_cycle(
                    connection, except_cycle_id=cycle_id
                )
                if other_cycle_active or not _scalp_can_coexist_for_cycle(
                    connection, cycle_id
                ):
                    raise PaperTradingError(
                        "Scalp positions may coexist only with manual positions and their own cycle."
                    )
                if take_profit is not None:
                    existing_positions = connection.execute(
                        """
                        SELECT positions.side, positions.entry_price, positions.volume
                        FROM paper_position_owners AS owners
                        JOIN open_positions AS positions USING (position_id)
                        WHERE owners.cycle_id = ? AND owners.origin = 'auto_scalp'
                        """,
                        (cycle_id,),
                    ).fetchall()
                    all_positions = [
                        *existing_positions,
                        {
                            "side": position.side,
                            "entry_price": str(position.entry_price),
                            "volume": str(position.volume),
                        },
                    ]
                    if any(
                        (item["side"] == "buy" and cycle.stop_loss >= Decimal(item["entry_price"]))
                        or (item["side"] == "sell" and cycle.stop_loss <= Decimal(item["entry_price"]))
                        for item in all_positions
                    ) or not _protection_contains_entry(
                        cycle.side,
                        _weighted_entry(all_positions),
                        cycle.stop_loss,
                        take_profit,
                    ):
                        raise PaperTradingError(
                            "Cycle protection must protect the shared stop and weighted entry."
                        )
                _ensure_position_id_available(connection, position.position_id)
                fill_index = cycle.fill_count + 1
                _insert_open_position(connection, position)
                connection.execute(
                    """
                    INSERT INTO paper_position_owners (
                        position_id, origin, cycle_id, fill_index
                    ) VALUES (?, 'auto_scalp', ?, ?)
                    """,
                    (position.position_id, cycle_id, fill_index),
                )
                if take_profit is None:
                    connection.execute(
                        "UPDATE paper_auto_cycles SET fill_count = ? WHERE cycle_id = ? AND status = 'active'",
                        (fill_index, cycle_id),
                    )
                else:
                    connection.execute(
                        "UPDATE paper_auto_cycles SET fill_count = ?, take_profit = ? WHERE cycle_id = ? AND status = 'active'",
                        (fill_index, str(take_profit), cycle_id),
                    )
                    connection.execute(
                        """
                        UPDATE open_positions SET stop_loss = ?, take_profit = ?
                        WHERE position_id IN (
                            SELECT position_id FROM paper_position_owners
                            WHERE cycle_id = ? AND origin = 'auto_scalp'
                        )
                        """,
                        (str(cycle.stop_loss), str(take_profit), cycle_id),
                    )
                _save_cursor(connection, position.symbol, cursor)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def update_scalp_cycle_protection(
        self, cycle_id: str, stop_loss: Decimal, take_profit: Decimal
    ) -> None:
        _require_positive_decimal(stop_loss, "Stop Loss")
        _require_positive_decimal(take_profit, "Take Profit")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT side, fill_count FROM paper_auto_cycles WHERE cycle_id = ? AND status = 'active'",
                    (cycle_id,),
                ).fetchone()
                if row is None:
                    raise PaperTradingError("Active scalp cycle was not found.")
                if not _protection_matches_side(row["side"], stop_loss, take_profit):
                    raise PaperTradingError(
                        "Stop Loss and Take Profit must be on the protective sides for the cycle direction."
                    )
                positions = connection.execute(
                    """
                    SELECT positions.side, positions.entry_price, positions.volume
                    FROM paper_position_owners AS owners
                    JOIN open_positions AS positions USING (position_id)
                    WHERE owners.cycle_id = ? AND owners.origin = 'auto_scalp'
                    """,
                    (cycle_id,),
                ).fetchall()
                if len(positions) != row["fill_count"] or not positions:
                    raise PaperTradingError("Scalp cycle membership is incomplete.")
                if any(
                    (position["side"] == "buy" and stop_loss >= Decimal(position["entry_price"]))
                    or (position["side"] == "sell" and stop_loss <= Decimal(position["entry_price"]))
                    for position in positions
                ) or not _protection_contains_entry(
                    row["side"],
                    _weighted_entry(positions),
                    stop_loss,
                    take_profit,
                ):
                    raise PaperTradingError(
                        "Cycle protection must protect the shared stop and weighted entry."
                    )
                connection.execute(
                    "UPDATE paper_auto_cycles SET stop_loss = ?, take_profit = ? WHERE cycle_id = ?",
                    (str(stop_loss), str(take_profit), cycle_id),
                )
                connection.execute(
                    """
                    UPDATE open_positions SET stop_loss = ?, take_profit = ?
                    WHERE position_id IN (
                        SELECT position_id FROM paper_position_owners
                        WHERE cycle_id = ? AND origin = 'auto_scalp'
                    )
                    """,
                    (str(stop_loss), str(take_profit), cycle_id),
                )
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
        """Cập nhật đồng bộ SL và TP cho vị thế Live (cho phép >= 0 khi đồng bộ từ MT5)."""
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
    ) -> None:
        """Hạch toán chốt lời một phần vị thế (giảm volume đang mở, cập nhật SL/TP mới và cộng lãi đã chốt vào balance)."""
        _require_positive_decimal(remaining_volume, "Remaining volume")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                acc_row = connection.execute(
                    "SELECT balance FROM paper_account WHERE id = 1"
                ).fetchone()
                row = connection.execute(
                    "SELECT volume, margin_used FROM open_positions WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
                if row is None or acc_row is None:
                    raise PaperTradingError("Open position was not found for partial close.")
                old_vol = Decimal(row["volume"])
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
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def upsert_live_position(
        self,
        position: PaperPosition,
        origin: Literal["manual", "auto_smc"] = "manual",
    ) -> bool:
        """Đồng bộ vị thế thực từ MT5 vào SQLite (cho phép nhiều lệnh manual/auto cùng tồn tại).
        Trả về True nếu đây là vị thế mới được thêm lần đầu vào open_positions.
        """
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if origin not in ("manual", "auto_smc"):
            raise PaperTradingError(f"Unsupported live position origin: {origin!r}.")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                _require_initialized_account(connection)
                in_closed = connection.execute(
                    "SELECT realized_pnl FROM closed_trades WHERE position_id = ?",
                    (position.position_id,),
                ).fetchone()
                if in_closed is not None:
                    # Nếu MT5 xác nhận ticket này ĐANG MỞ thật sự trên sàn (bản ghi closed trước đó là giả/lỗi sync),
                    # tự động gỡ bản ghi đóng giả và khôi phục lại vào open_positions.
                    connection.execute(
                        "DELETE FROM closed_trades WHERE position_id = ?",
                        (position.position_id,),
                    )
                    try:
                        acc = connection.execute(
                            "SELECT balance FROM paper_account WHERE id = 1"
                        ).fetchone()
                        if acc is not None:
                            restored_bal = Decimal(acc["balance"]) - Decimal(in_closed["realized_pnl"])
                            connection.execute(
                                "UPDATE paper_account SET balance = ? WHERE id = 1",
                                (str(restored_bal),),
                            )
                    except Exception:
                        pass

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

    def close_scalp_cycle(
        self, cycle_id: str, trades: list[PaperTrade], closed_at_msc: int
    ) -> None:
        if (
            isinstance(closed_at_msc, bool)
            or not isinstance(closed_at_msc, int)
            or closed_at_msc < 0
        ):
            raise PaperTradingError("Cycle close timestamp must be a non-negative integer.")
        if not isinstance(trades, list) or not trades:
            raise PaperTradingError("Cycle close requires every open scalp trade.")
        if any(
            not isinstance(trade, PaperTrade)
            or not isinstance(trade.position, PaperPosition)
            for trade in trades
        ):
            raise PaperTradingError("Cycle close requires valid paper trades.")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                cycle_row = connection.execute(
                    "SELECT * FROM paper_auto_cycles WHERE cycle_id = ? AND status = 'active'",
                    (cycle_id,),
                ).fetchone()
                if cycle_row is None:
                    raise PaperTradingError("Active scalp cycle was not found.")
                cycle = _scalp_cycle_from_row(cycle_row)
                position_rows = connection.execute(
                    f"""
                    SELECT {_POSITION_COLUMNS}
                    FROM paper_position_owners AS owners
                    JOIN open_positions AS positions USING (position_id)
                    WHERE owners.cycle_id = ? AND owners.origin = 'auto_scalp'
                    ORDER BY owners.fill_index
                    """,
                    (cycle_id,),
                ).fetchall()
                stored_positions = [_position_from_row(row) for row in position_rows]
                by_id = {trade.position.position_id: trade for trade in trades}
                expected_ids = {position.position_id for position in stored_positions}
                if (
                    len(stored_positions) != cycle.fill_count
                    or len(by_id) != len(trades)
                    or set(by_id) != expected_ids
                ):
                    raise PaperTradingError(
                        "Cycle close trades must match every open scalp position exactly once."
                    )
                reasons: set[str] = set()
                pnl = Decimal("0")
                for position in stored_positions:
                    trade = by_id[position.position_id]
                    _validate_cycle_trade(trade, position, closed_at_msc)
                    reasons.add(trade.reason)
                    pnl += trade.realized_pnl
                if len(reasons) != 1:
                    raise PaperTradingError("All cycle trades must share one close reason.")
                account = connection.execute(
                    "SELECT balance FROM paper_account WHERE id = 1"
                ).fetchone()
                if account is None:
                    raise PaperTradingError("Paper trading account has not been initialized.")
                new_balance = Decimal(account["balance"]) + pnl
                connection.execute(
                    "UPDATE paper_account SET balance = ? WHERE id = 1",
                    (str(new_balance),),
                )
                for position in stored_positions:
                    trade = by_id[position.position_id]
                    connection.execute(
                        "DELETE FROM open_positions WHERE position_id = ?",
                        (position.position_id,),
                    )
                    connection.execute(
                        f"""
                        INSERT INTO closed_trades (
                            {_POSITION_COLUMNS}, exit_price, closed_at_msc, reason, realized_pnl
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        _position_values(trade.position)
                        + (
                            str(trade.exit_price),
                            trade.closed_at_msc,
                            trade.reason,
                            str(trade.realized_pnl),
                        ),
                    )
                connection.execute(
                    """
                    UPDATE paper_auto_cycles
                    SET status = 'closed', closed_at_msc = ?, close_reason = ?, realized_pnl = ?
                    WHERE cycle_id = ? AND status = 'active'
                    """,
                    (closed_at_msc, next(iter(reasons)), str(pnl), cycle_id),
                )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def close_position(self, position_id: str, trade: PaperTrade) -> None:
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
                if stored_position != trade.position:
                    raise PaperTradingError("Closed trade does not match the stored position.")
                owner = connection.execute(
                    "SELECT origin FROM paper_position_owners WHERE position_id = ?",
                    (position_id,),
                ).fetchone()
                if owner is not None and owner["origin"] == "auto_scalp":
                    raise PaperTradingError(
                        "Scalp cycle positions must be closed together."
                    )

                account = connection.execute(
                    "SELECT balance FROM paper_account WHERE id = 1"
                ).fetchone()
                if account is None:
                    raise PaperTradingError("Paper trading account has not been initialized.")
                new_balance = Decimal(account["balance"]) + trade.realized_pnl
                connection.execute(
                    "UPDATE paper_account SET balance = ? WHERE id = 1",
                    (str(new_balance),),
                )
                connection.execute(
                    "DELETE FROM open_positions WHERE position_id = ?",
                    (position_id,),
                )
                connection.execute(
                    f"""
                    INSERT INTO closed_trades (
                        {_POSITION_COLUMNS}, exit_price, closed_at_msc, reason, realized_pnl
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    _position_values(trade.position)
                    + (
                        str(trade.exit_price),
                        trade.closed_at_msc,
                        trade.reason,
                        str(trade.realized_pnl),
                    ),
                )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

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


def _scalp_cycle_from_row(row: sqlite3.Row) -> PaperScalpCycle:
    pnl = row["realized_pnl"]
    return PaperScalpCycle(
        cycle_id=str(row["cycle_id"]),
        symbol=str(row["symbol"]),
        side=row["side"],
        stop_loss=Decimal(row["stop_loss"]),
        frozen_atr=Decimal(row["frozen_atr"]),
        initial_equity=Decimal(row["initial_equity"]),
        risk_budget=Decimal(row["risk_budget"]),
        take_profit=Decimal(row["take_profit"]),
        fill_count=int(row["fill_count"]),
        opened_at_msc=int(row["opened_at_msc"]),
        status=row["status"],
        closed_at_msc=None if row["closed_at_msc"] is None else int(row["closed_at_msc"]),
        close_reason=row["close_reason"],
        realized_pnl=None if pnl is None else Decimal(pnl),
    )


def _validate_new_scalp_cycle(cycle: PaperScalpCycle) -> None:
    if not isinstance(cycle.cycle_id, str) or not cycle.cycle_id.strip():
        raise PaperTradingError("Scalp cycle must include an ID.")
    if not isinstance(cycle.symbol, str) or not cycle.symbol.strip():
        raise PaperTradingError("Scalp cycle must include a symbol.")
    if cycle.side not in ("buy", "sell"):
        raise PaperTradingError(f"Unsupported scalp cycle side: {cycle.side!r}.")
    for value, label in (
        (cycle.stop_loss, "Cycle Stop Loss"),
        (cycle.frozen_atr, "Frozen ATR"),
        (cycle.initial_equity, "Initial equity"),
        (cycle.risk_budget, "Cycle risk budget"),
        (cycle.take_profit, "Cycle Take Profit"),
    ):
        _require_positive_decimal(value, label)
    if cycle.risk_budget > cycle.initial_equity * Decimal("0.02"):
        raise PaperTradingError("Scalp cycle risk budget must not exceed 2% of initial equity.")
    if (
        isinstance(cycle.fill_count, bool)
        or not isinstance(cycle.fill_count, int)
        or cycle.fill_count != 1
    ):
        raise PaperTradingError("A new scalp cycle must have exactly one initial fill.")
    if (
        isinstance(cycle.opened_at_msc, bool)
        or not isinstance(cycle.opened_at_msc, int)
        or cycle.opened_at_msc < 0
    ):
        raise PaperTradingError("Cycle open timestamp must be a non-negative integer.")
    if cycle.status != "active":
        raise PaperTradingError("A new scalp cycle must be active.")
    if (
        cycle.closed_at_msc is not None
        or cycle.close_reason is not None
        or cycle.realized_pnl is not None
    ):
        raise PaperTradingError("An active scalp cycle cannot have close metadata.")
    if not _protection_matches_side(cycle.side, cycle.stop_loss, cycle.take_profit):
        raise PaperTradingError("Scalp cycle protection is invalid for its direction.")


def _validate_cycle_position(
    cycle: PaperScalpCycle, position: PaperPosition, *, initial: bool
) -> None:
    if not position.position_id or not position.symbol:
        raise PaperTradingError("Position must include an ID and symbol.")
    if position.symbol != cycle.symbol or position.side != cycle.side:
        raise PaperTradingError("Scalp position symbol and side must match its cycle.")
    if position.stop_loss != cycle.stop_loss or position.take_profit != cycle.take_profit:
        raise PaperTradingError("Scalp position protection must match its cycle.")
    if isinstance(position.opened_at_msc, bool) or not isinstance(position.opened_at_msc, int):
        raise PaperTradingError("Position open timestamp must be an integer.")
    if position.opened_at_msc < cycle.opened_at_msc:
        raise PaperTradingError("Scalp position cannot predate its cycle.")
    if initial and position.opened_at_msc != cycle.opened_at_msc:
        raise PaperTradingError("Initial scalp fill timestamp must match its cycle.")
    if position.side not in ("buy", "sell"):
        raise PaperTradingError(f"Unsupported position side: {position.side!r}.")
    for value, label in (
        (position.volume, "Position volume"),
        (position.entry_price, "Position entry price"),
        (position.stop_loss, "Position Stop Loss"),
        (position.take_profit, "Position Take Profit"),
        (position.margin_used, "Position margin"),
    ):
        _require_positive_decimal(value, label)
    if not _protection_contains_entry(
        position.side, position.entry_price, position.stop_loss, position.take_profit
    ):
        raise PaperTradingError("Scalp position protection is invalid for its direction.")


def _protection_matches_side(side: str, stop_loss: Decimal, take_profit: Decimal) -> bool:
    if side == "buy":
        return stop_loss < take_profit
    if side == "sell":
        return take_profit < stop_loss
    return False


def _protection_contains_entry(
    side: str, entry_price: Decimal, stop_loss: Decimal, take_profit: Decimal
) -> bool:
    if side == "buy":
        return stop_loss < entry_price < take_profit
    if side == "sell":
        return take_profit < entry_price < stop_loss
    return False


def _weighted_entry(positions: Sequence[sqlite3.Row | dict[str, str]]) -> Decimal:
    total_volume = sum((Decimal(position["volume"]) for position in positions), Decimal("0"))
    if total_volume <= 0:
        raise PaperTradingError("Scalp cycle has no valid open volume.")
    return sum(
        (
            Decimal(position["entry_price"]) * Decimal(position["volume"])
            for position in positions
        ),
        Decimal("0"),
    ) / total_volume


def _validate_cycle_trade(
    trade: PaperTrade, position: PaperPosition, closed_at_msc: int
) -> None:
    if not isinstance(trade, PaperTrade) or trade.position != position:
        raise PaperTradingError("Cycle close trade does not match its stored position.")
    if (
        isinstance(trade.closed_at_msc, bool)
        or not isinstance(trade.closed_at_msc, int)
        or trade.closed_at_msc != closed_at_msc
    ):
        raise PaperTradingError("Cycle close timestamp does not match every trade.")
    if closed_at_msc < position.opened_at_msc:
        raise PaperTradingError("Cycle close cannot predate an open fill.")
    if trade.reason not in ("manual", "stop_loss", "take_profit"):
        raise PaperTradingError(f"Unsupported trade close reason: {trade.reason!r}.")
    _require_positive_decimal(trade.exit_price, "Trade exit price")
    if not isinstance(trade.realized_pnl, Decimal) or not trade.realized_pnl.is_finite():
        raise PaperTradingError("Realized P&L must be a finite decimal value.")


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


def _validate_cursor(symbol: str, cursor: str) -> None:
    if (
        not isinstance(symbol, str)
        or not symbol.strip()
        or not isinstance(cursor, str)
        or not cursor.strip()
    ):
        raise PaperTradingError("Scalp fill requires a symbol and tick cursor.")


def _has_active_scalp_cycle(
    connection: sqlite3.Connection, except_cycle_id: str | None = None
) -> bool:
    if except_cycle_id is None:
        row = connection.execute(
            "SELECT 1 FROM paper_auto_cycles WHERE status = 'active' LIMIT 1"
        ).fetchone()
    else:
        row = connection.execute(
            "SELECT 1 FROM paper_auto_cycles WHERE status = 'active' AND cycle_id != ? LIMIT 1",
            (except_cycle_id,),
        ).fetchone()
    return row is not None


def _ensure_scalp_can_coexist(connection: sqlite3.Connection) -> None:
    rows = connection.execute(
        """
        SELECT owners.origin
        FROM open_positions AS positions
        LEFT JOIN paper_position_owners AS owners USING (position_id)
        """
    ).fetchall()
    if any(row["origin"] != "manual" for row in rows):
        raise PaperTradingError(
            "A scalp cycle may coexist only with explicitly tagged manual positions."
        )
    if len(rows) > 1:
        raise PaperTradingError("Only one independent manual position is allowed.")


def _scalp_can_coexist_for_cycle(
    connection: sqlite3.Connection, cycle_id: str
) -> bool:
    rows = connection.execute(
        """
        SELECT owners.origin, owners.cycle_id
        FROM open_positions AS positions
        LEFT JOIN paper_position_owners AS owners USING (position_id)
        """
    ).fetchall()
    manual_count = 0
    for row in rows:
        if row["origin"] == "manual":
            manual_count += 1
        elif row["origin"] != "auto_scalp" or row["cycle_id"] != cycle_id:
            return False
    if manual_count > 1:
        return False
    member_count = connection.execute(
        """
        SELECT COUNT(*) AS count
        FROM paper_position_owners AS owners
        JOIN open_positions AS positions USING (position_id)
        WHERE owners.cycle_id = ? AND owners.origin = 'auto_scalp'
        """,
        (cycle_id,),
    ).fetchone()["count"]
    cycle_row = connection.execute(
        "SELECT fill_count FROM paper_auto_cycles WHERE cycle_id = ? AND status = 'active'",
        (cycle_id,),
    ).fetchone()
    return cycle_row is not None and member_count == cycle_row["fill_count"]


def _insert_scalp_cycle(connection: sqlite3.Connection, cycle: PaperScalpCycle) -> None:
    connection.execute(
        """
        INSERT INTO paper_auto_cycles (
            cycle_id, symbol, side, stop_loss, frozen_atr, initial_equity,
            risk_budget, take_profit, fill_count, opened_at_msc, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active')
        """,
        (
            cycle.cycle_id,
            cycle.symbol,
            cycle.side,
            str(cycle.stop_loss),
            str(cycle.frozen_atr),
            str(cycle.initial_equity),
            str(cycle.risk_budget),
            str(cycle.take_profit),
            cycle.fill_count,
            cycle.opened_at_msc,
        ),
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
    return PaperTrade(
        position=_position_from_row(row),
        exit_price=Decimal(row["exit_price"]),
        closed_at_msc=int(row["closed_at_msc"]),
        reason=row["reason"],
        realized_pnl=Decimal(row["realized_pnl"]),
    )


def _require_positive_decimal(value: Decimal, label: str) -> None:
    if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
        raise PaperTradingError(f"{label} must be a positive finite decimal value.")

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
import sqlite3
from typing import Iterator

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


@dataclass(frozen=True)
class PaperAutoState:
    enabled: bool
    setup_json: str | None
    baseline_date: str | None
    baseline_equity: Decimal | None


class PaperStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        if self.db_path != Path(":memory:"):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=5, isolation_level=None)
        connection.row_factory = sqlite3.Row
        try:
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
                        baseline_equity TEXT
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

    def get_auto_state(self) -> PaperAutoState:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT enabled, setup_json, baseline_date, baseline_equity
                FROM paper_auto_state WHERE id = 1
                """
            ).fetchone()
        if row is None:
            return PaperAutoState(False, None, None, None)
        equity = row["baseline_equity"]
        return PaperAutoState(
            enabled=bool(row["enabled"]),
            setup_json=row["setup_json"],
            baseline_date=row["baseline_date"],
            baseline_equity=None if equity is None else Decimal(equity),
        )

    def save_auto_state(self, state: PaperAutoState) -> None:
        if not isinstance(state.enabled, bool):
            raise PaperTradingError("Auto trading enabled state must be a boolean.")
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
            connection.execute(
                """
                INSERT INTO paper_auto_state (
                    id, enabled, setup_json, baseline_date, baseline_equity
                ) VALUES (1, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    enabled = excluded.enabled,
                    setup_json = excluded.setup_json,
                    baseline_date = excluded.baseline_date,
                    baseline_equity = excluded.baseline_equity
                """,
                (
                    int(state.enabled),
                    state.setup_json,
                    state.baseline_date,
                    None if state.baseline_equity is None else str(state.baseline_equity),
                ),
            )

    def open_position(self, position: PaperPosition, cursor: str | None = None) -> None:
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                if connection.execute(
                    "SELECT 1 FROM paper_account WHERE id = 1"
                ).fetchone() is None:
                    raise PaperTradingError("Paper trading account has not been initialized.")
                if connection.execute(
                    "SELECT 1 FROM open_positions LIMIT 1"
                ).fetchone() is not None:
                    raise PaperTradingError("Only one open paper position is allowed.")
                existing = connection.execute(
                    """
                    SELECT 1 FROM open_positions WHERE position_id = ?
                    UNION ALL
                    SELECT 1 FROM closed_trades WHERE position_id = ?
                    LIMIT 1
                    """,
                    (position.position_id, position.position_id),
                ).fetchone()
                if existing is not None:
                    raise PaperTradingError("Position ID has already been used.")
                connection.execute(
                    f"INSERT INTO open_positions ({_POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    _position_values(position),
                )
                if cursor is not None:
                    connection.execute(
                        """
                        INSERT INTO tick_cursors (symbol, cursor) VALUES (?, ?)
                        ON CONFLICT(symbol) DO UPDATE SET cursor = excluded.cursor
                        """,
                        (position.symbol, cursor),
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

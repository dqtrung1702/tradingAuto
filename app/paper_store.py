from __future__ import annotations

import atexit
from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
from typing import Iterator, Literal, Sequence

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
    if origin in ("manual", "auto_smc"):
        return True
    if (origin.startswith("auto_l") or origin.startswith("auto_b")) and origin[6:].isdigit():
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
    # Tham số độc lập hoàn toàn cho Luồng 2 (Behavioral Key Liquidity Sweep)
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
)


def _ensure_l2_auto_state_columns(
    connection: sqlite3.Connection,
    table_name: str,
    existing_cols: set[str],
) -> None:
    """Thêm các cột tham số độc lập Luồng 2 nếu bảng cũ chưa có và đồng bộ giá trị khởi tạo từ L1."""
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


def _close_all_wal_anchors() -> None:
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
        """Giữ 1 kết nối nhàn rỗi cho DB trong thư mục data/ để SQLite không xóa/tạo lại file -wal/-shm
        sau mỗi câu truy vấn (ngăn Windows Defender MsMpEng & Explorer Desktop ngốn 100% CPU)."""
        if self.db_path == Path(":memory:"):
            return
        try:
            resolved = str(self.db_path.resolve())
            tmp_root = str(Path(tempfile.gettempdir()).resolve())
            if resolved.lower().startswith(tmp_root.lower()):
                return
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
                self._ensure_wal_anchor()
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
                        l2_min_pool_score, l2_allow_counter_setup, l2_live_mode
                    ) VALUES (1, 0, NULL, NULL, NULL, 'smc', '3m_9m_1h', '3min', '9min', '1h', 0.5, 0, 0.8, 2, 1.0, 1.2, 0.12, 1, '3m_9m_1h', '3min', '9min', '1h', 0.8, 2, 0.025, 1.6, 1.3, 2.0, NULL, NULL, NULL)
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
                        l2_live_mode INTEGER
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
        """Truy vấn origin cho cả danh sách `position_ids` chỉ trong 1 kết nối SQLite duy nhất."""
        unique_ids = [str(pid) for pid in dict.fromkeys(position_ids) if pid]
        if not unique_ids:
            return {}
        placeholders = ",".join("?" for _ in unique_ids)
        out: dict[str, str] = {}
        with self._connection() as connection:
            owner_rows = connection.execute(
                f"SELECT position_id, origin FROM paper_position_owners WHERE position_id IN ({placeholders})",
                tuple(unique_ids),
            ).fetchall()
            for r in owner_rows:
                out[str(r["position_id"])] = str(r["origin"])
            missing = [pid for pid in unique_ids if pid not in out]
            if missing:
                miss_ph = ",".join("?" for _ in missing)
                leg_rows = connection.execute(
                    f"""
                    SELECT position_id FROM open_positions WHERE position_id IN ({miss_ph})
                    UNION
                    SELECT position_id FROM closed_trades WHERE position_id IN ({miss_ph})
                    """,
                    tuple(missing) + tuple(missing),
                ).fetchall()
                for r in leg_rows:
                    out[str(r["position_id"])] = "legacy"
        return out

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
            float(getattr(state, "displacement_mult", 0.5) or 0.5),
            int(getattr(state, "bypass_daily_loss", False) or False),
            float(getattr(state, "buffer_atr_mult", 0.8) or 0.8),
            int(getattr(state, "swing_left", 2) or 2),
            float(getattr(state, "max_penetration_atr", 1.0) or 1.0),
            float(getattr(state, "min_wick_body_ratio", 1.2) or 1.2),
            float(getattr(state, "eqh_tolerance_atr", 0.12) or 0.12),
            int(bool(getattr(state, "l2_enabled", True))),
            getattr(state, "l2_timeframe_preset", None) or getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h",
            getattr(state, "l2_trigger_tf", None) or getattr(state, "trigger_tf", "3min") or "3min",
            getattr(state, "l2_setup_tf", None) or getattr(state, "setup_tf", "9min") or "9min",
            getattr(state, "l2_macro_tf", None) or getattr(state, "macro_tf", "1h") or "1h",
            float(getattr(state, "l2_buffer_atr_mult", 0.8) or 0.8),
            int(getattr(state, "l2_swing_left", 2) or 2),
            float(getattr(state, "l2_min_penetration_atr", 0.025) or 0.025),
            float(getattr(state, "l2_primary_rr", 1.6) or 1.6),
            float(getattr(state, "l2_min_opposing_rr", 1.3) or 1.3),
            float(getattr(state, "l2_max_opposing_rr", 2.0) or 2.0),
            None if l2_pool_score_val is None else float(l2_pool_score_val),
            None if l2_counter_val is None else int(bool(l2_counter_val)),
            None if l2_live_val is None else int(bool(l2_live_val)),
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
                        max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr,
                        l2_enabled, l2_timeframe_preset, l2_trigger_tf, l2_setup_tf, l2_macro_tf,
                        l2_buffer_atr_mult, l2_swing_left, l2_min_penetration_atr,
                        l2_primary_rr, l2_min_opposing_rr, l2_max_opposing_rr,
                        l2_min_pool_score, l2_allow_counter_setup, l2_live_mode
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                        eqh_tolerance_atr = excluded.eqh_tolerance_atr,
                        l2_enabled = excluded.l2_enabled,
                        l2_timeframe_preset = excluded.l2_timeframe_preset,
                        l2_trigger_tf = excluded.l2_trigger_tf,
                        l2_setup_tf = excluded.l2_setup_tf,
                        l2_macro_tf = excluded.l2_macro_tf,
                        l2_buffer_atr_mult = excluded.l2_buffer_atr_mult,
                        l2_swing_left = excluded.l2_swing_left,
                        l2_min_penetration_atr = excluded.l2_min_penetration_atr,
                        l2_primary_rr = excluded.l2_primary_rr,
                        l2_min_opposing_rr = excluded.l2_min_opposing_rr,
                        l2_max_opposing_rr = excluded.l2_max_opposing_rr,
                        l2_min_pool_score = excluded.l2_min_pool_score,
                        l2_allow_counter_setup = excluded.l2_allow_counter_setup,
                        l2_live_mode = excluded.l2_live_mode
                    """,
                    (sym_clean, *common_params),
                )
            connection.execute(
                """
                INSERT INTO paper_auto_state (
                    id, enabled, setup_json, baseline_date, baseline_equity,
                    strategy_mode, timeframe_preset, trigger_tf, setup_tf, macro_tf,
                    displacement_mult, bypass_daily_loss, buffer_atr_mult, swing_left,
                    max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr,
                    l2_enabled, l2_timeframe_preset, l2_trigger_tf, l2_setup_tf, l2_macro_tf,
                    l2_buffer_atr_mult, l2_swing_left, l2_min_penetration_atr,
                    l2_primary_rr, l2_min_opposing_rr, l2_max_opposing_rr,
                    l2_min_pool_score, l2_allow_counter_setup, l2_live_mode
                ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    eqh_tolerance_atr = excluded.eqh_tolerance_atr,
                    l2_enabled = excluded.l2_enabled,
                    l2_timeframe_preset = excluded.l2_timeframe_preset,
                    l2_trigger_tf = excluded.l2_trigger_tf,
                    l2_setup_tf = excluded.l2_setup_tf,
                    l2_macro_tf = excluded.l2_macro_tf,
                    l2_buffer_atr_mult = excluded.l2_buffer_atr_mult,
                    l2_swing_left = excluded.l2_swing_left,
                    l2_min_penetration_atr = excluded.l2_min_penetration_atr,
                    l2_primary_rr = excluded.l2_primary_rr,
                    l2_min_opposing_rr = excluded.l2_min_opposing_rr,
                    l2_max_opposing_rr = excluded.l2_max_opposing_rr,
                    l2_min_pool_score = excluded.l2_min_pool_score,
                    l2_allow_counter_setup = excluded.l2_allow_counter_setup,
                    l2_live_mode = excluded.l2_live_mode
                """,
                common_params,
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
                    ]
                    if same_sym:
                        raise PaperTradingError(
                            f"Auto SMC position cannot coexist with an open position for {position.symbol}."
                        )
                else:
                    if any(row["origin"] != "manual" for row in open_rows):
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
        origin: str = "manual",
    ) -> bool:
        """Đồng bộ vị thế thực từ MT5 vào SQLite (cho phép nhiều lệnh manual/auto cùng tồn tại).
        Trả về True nếu đây là vị thế mới được thêm lần đầu vào open_positions.
        """
        if not position.position_id or not position.symbol:
            raise PaperTradingError("Position must include an ID and symbol.")
        if not _is_supported_position_origin(origin):
            raise PaperTradingError(f"Unsupported live position origin: {origin!r}.")
        with self._connection() as connection:
            # Fast-path chỉ đọc (không khóa ghi BEGIN IMMEDIATE) khi vị thế đang mở không thay đổi thông số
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

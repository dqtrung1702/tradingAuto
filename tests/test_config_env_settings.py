from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app.configs.env_settings import resolve_default_symbol


class ResolveDefaultSymbolConnectionTests(unittest.TestCase):
    def test_closes_sqlite_connection_after_reading_selected_symbol(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper.sqlite3"
            connection = sqlite3.connect(db_path)
            connection.execute(
                "CREATE TABLE paper_selected_symbol (id INTEGER PRIMARY KEY, symbol TEXT)"
            )
            connection.execute(
                "INSERT INTO paper_selected_symbol (id, symbol) VALUES (1, 'BTCUSDc')"
            )
            connection.commit()
            connection.close()

            real_connect = sqlite3.connect
            opened_connections: list[sqlite3.Connection] = []

            def track_connection(*args, **kwargs) -> sqlite3.Connection:
                connection = real_connect(*args, **kwargs)
                opened_connections.append(connection)
                return connection

            with patch(
                "app.configs.env_settings.sqlite3.connect",
                side_effect=track_connection,
            ):
                self.assertEqual(resolve_default_symbol(str(db_path)), "BTCUSDc")

            self.assertEqual(len(opened_connections), 1)
            try:
                with self.assertRaises(sqlite3.ProgrammingError):
                    opened_connections[0].execute("SELECT 1")
            finally:
                opened_connections[0].close()


if __name__ == "__main__":
    unittest.main()

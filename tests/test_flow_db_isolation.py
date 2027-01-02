from __future__ import annotations

import ast
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from app import experimental_flows
from app.config import Settings
from app.paper_store import PaperStore
from tests.flow_test_support import create_isolated_experimental_flow_manager


class ExperimentalFlowDatabaseIsolationTests(unittest.TestCase):
    def test_manager_initializes_flow_stores_outside_repository_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            temp_root = Path(tmp).resolve()
            config_store = PaperStore(temp_root / "config.sqlite3")
            config_store.initialize()
            settings = Settings(
                _env_file=None,
                paper_db_path=str(config_store.db_path),
            )
            repository_data = (Path(experimental_flows.ROOT_DIR) / "data").resolve()
            original_init = PaperStore.__init__

            def guarded_init(store: PaperStore, db_path: str | Path, *args, **kwargs) -> None:
                candidate = Path(db_path)
                if not candidate.is_absolute():
                    candidate = Path(experimental_flows.ROOT_DIR) / candidate
                resolved = candidate.resolve()
                if resolved == repository_data or repository_data in resolved.parents:
                    raise AssertionError(
                        f"test tried to initialize repository data database: {resolved}"
                    )
                original_init(store, db_path, *args, **kwargs)

            with patch.object(PaperStore, "__init__", new=guarded_init):
                manager = create_isolated_experimental_flow_manager(
                    temp_root,
                    experimental_flows.ExperimentalFlowManager,
                    MagicMock(),
                    settings,
                    config_store=config_store,
                )

            self.assertEqual(len(manager.runners), len(experimental_flows.DEFAULT_EXPERIMENTAL_FLOWS))
            expected_db_paths = {
                config.flow_id: config.db_path
                for config in experimental_flows.DEFAULT_EXPERIMENTAL_FLOWS
            }
            for runner in manager.runners.values():
                store_path = Path(runner.store.db_path).resolve()
                self.assertIn(temp_root, store_path.parents)
                self.assertEqual(
                    runner.config.db_path,
                    expected_db_paths[runner.config.flow_id],
                )

    def test_test_suite_routes_manager_construction_through_isolation_helper(self) -> None:
        test_root = Path(__file__).resolve().parent
        direct_calls: list[str] = []
        manager_names = {"ExperimentalFlowManager", "FlowManager"}
        for test_file in test_root.glob("test_*.py"):
            tree = ast.parse(test_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                if (
                    isinstance(func, ast.Name)
                    and func.id in manager_names
                ) or (
                    isinstance(func, ast.Attribute)
                    and func.attr in manager_names
                ):
                    direct_calls.append(test_file.name)

        self.assertEqual(direct_calls, [])


if __name__ == "__main__":
    unittest.main()
